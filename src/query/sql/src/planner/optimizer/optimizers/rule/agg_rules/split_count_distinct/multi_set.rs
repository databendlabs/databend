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

//! Two-stage plan of an aggregate whose distinct calls use two or more key sets:
//!
//! ```text
//! Aggregate: GROUP BY G; sum0(hit) per distinct, merge(masked partial) per companion
//! └── EvalScalar: hit flags, first-branch masks
//!     └── Aggregate: GroupingSets { G ∪ D_s per set }; partial companions
//!         └── EvalScalar: one nullable key per extra column
//! ```
//!
//! The grouping sets run over dedicated nullable keys, so companions keep reading untouched
//! input columns (the `check_grouping_sets_inputs` invariant). Every input row appears once per
//! branch, so distinct calls count only rows of their own branch, `MIN`/`MAX` roll up all
//! branches by idempotence, and `COUNT`/`SUM0`/`SUM` roll up only the first branch.

use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;

use super::classify::ClassifiedAggregate;
use super::classify::CompanionOp;
use super::classify::SplitItem;
use super::single_set::UINT64;
use super::single_set::assemble;
use super::single_set::call;
use super::single_set::cast;
use super::single_set::column;
use super::single_set::companion_outer;
use super::single_set::companion_partial;
use super::single_set::derive;
use super::single_set::distinct_outer;
use super::single_set::eval_into;
use super::single_set::hit_flag;
use super::single_set::item_of;
use super::single_set::literal;
use super::single_set::to_nullable;
use crate::MetadataRef;
use crate::optimizer::ir::SExpr;
use crate::plans::Aggregate;
use crate::plans::BoundColumnRef;
use crate::plans::EvalScalar;
use crate::plans::GroupingSets;
use crate::plans::MAX_GROUPING_KEYS;

/// Returns `None` if the grouping sets need more keys than `MAX_GROUPING_KEYS`.
pub(super) fn build_multi_set_plan(
    agg: &Aggregate,
    classified: ClassifiedAggregate<'_>,
    child: Arc<SExpr>,
    metadata: &MetadataRef,
) -> Result<Option<SExpr>> {
    let extra_cols = &classified.extra_cols;
    if agg.group_items.len() + extra_cols.len() > MAX_GROUPING_KEYS {
        return Ok(None);
    }

    let mut inner = Aggregate {
        group_items: agg.group_items.clone(),
        // Keeps the grouping sets on `AggregateExpand` instead of a `UnionAll` of aggregates.
        from_distinct: true,
        ..Default::default()
    };
    let mut bottom = Vec::with_capacity(extra_cols.len());
    let mut keys = Vec::with_capacity(extra_cols.len());
    for col in extra_cols {
        let name = format!(
            "__distinct_key_{}_{}",
            col.column.column_name, col.column.index
        );
        let value = to_nullable(column(col), &col.column.data_type);
        let ty = col.column.data_type.wrap_nullable();
        let key = eval_into(&mut bottom, metadata, name, ty, value);
        inner.group_items.push(item_of(&key));
        keys.push(key);
    }
    let grouping_id = derive(
        metadata,
        "_grouping_id".to_string(),
        DataType::Number(NumberDataType::UInt32),
    );
    inner.group_items.push(item_of(&grouping_id));

    let sets = classified
        .distinct_sets
        .iter()
        .map(|&set| {
            let set_keys = keys
                .iter()
                .enumerate()
                .filter(|(i, _)| set & (1 << i) != 0)
                .map(|(_, key)| key.column.index);
            agg.group_items
                .iter()
                .map(|g| g.index)
                .chain(set_keys)
                .collect()
        })
        .collect();
    let grouping_sets = GroupingSets {
        grouping_id_index: grouping_id.column.index,
        sets,
    };
    let set_ids = grouping_sets.grouping_ids(inner.group_items.iter().map(|item| item.index));
    inner.grouping_sets = Some(grouping_sets);

    let is_set = |set_idx: usize| {
        call("eq", vec![
            column(&grouping_id),
            literal(Scalar::Number(NumberScalar::UInt32(set_ids[set_idx]))),
        ])
    };
    // An extra column reads its nullable key; a group key reads itself.
    let key_of = |col: &BoundColumnRef| {
        extra_cols
            .iter()
            .position(|c| c.column.index == col.column.index)
            .map_or_else(|| column(col), |i| column(&keys[i]))
    };

    let mut mid = Vec::new();
    let mut outer_aggs = Vec::with_capacity(classified.items.len());
    for item in classified.items {
        outer_aggs.push(match item {
            SplitItem::Distinct(dc) => {
                // Only an originally nullable key can be NULL on its own branch.
                let not_nulls = dc
                    .args
                    .iter()
                    .filter(|col| col.column.data_type.is_nullable())
                    .map(|col| call("is_not_null", vec![key_of(col)]));
                let conds = std::iter::once(is_set(dc.set_idx)).chain(not_nulls);
                let hit = hit_flag(&dc, conds, &mut mid, metadata)?;
                distinct_outer(&dc, "sum0", Some(hit))
            }
            SplitItem::Companion(comp) => {
                let partial = companion_partial(&comp, &mut inner, metadata);
                let masked_name = format!("__split_distinct_b0_{}", comp.output_index);
                let arg = match comp.op {
                    CompanionOp::Min | CompanionOp::Max => partial.clone(),
                    CompanionOp::Count | CompanionOp::Sum0 => {
                        let value = call("if", vec![
                            is_set(0)?,
                            column(&partial),
                            literal(0u64.into()),
                        ])?;
                        eval_into(&mut mid, metadata, masked_name, UINT64, value)
                    }
                    CompanionOp::Sum => {
                        let partial_ty = partial.column.data_type.as_ref();
                        let ty = partial_ty.wrap_nullable();
                        let value = call("if", vec![
                            is_set(0)?,
                            to_nullable(column(&partial), partial_ty),
                            cast(literal(Scalar::Null), ty.clone()),
                        ])?;
                        eval_into(&mut mid, metadata, masked_name, ty, value)
                    }
                };
                companion_outer(&comp, &partial, &arg)
            }
        });
    }

    let child = Arc::new(SExpr::create_unary(
        Arc::new(EvalScalar { items: bottom }.into()),
        child,
    ));
    Ok(Some(assemble(agg, inner, child, mid, outer_aggs)))
}
