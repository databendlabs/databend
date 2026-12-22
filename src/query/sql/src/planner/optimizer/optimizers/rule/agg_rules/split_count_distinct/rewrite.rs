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

//! Builds the two-stage deduplication plan of a classified aggregate:
//!
//! ```text
//! Aggregate: GROUP BY G; count(..) | sum0(hit) per distinct, merge(partial) per companion
//! └── [EvalScalar: hit flags, branch-masked companions]
//!     └── Aggregate: GROUP BY G ∪ keys [GroupingSets]; partial companions
//!         └── [EvalScalar: one nullable key per extra column]
//! ```
//!
//! With one distinct key set, the inner aggregate groups by `G ∪ extra_cols` directly. With two
//! or more sets, it groups by one grouping set `G ∪ D_s` per set (`AggregateExpand`) over
//! dedicated nullable keys, so companions keep reading untouched input columns (the
//! `check_grouping_sets_inputs` invariant). Every input row then appears once per branch, so
//! distinct calls count only rows of their own branch, `MIN`/`MAX` roll up all branches by
//! idempotence, and `COUNT`/`SUM0`/`SUM` roll up only the first branch.

use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;

use super::classify::ClassifiedAggregate;
use super::classify::CompanionOp;
use super::classify::SplitItem;
use crate::ColumnBindingBuilder;
use crate::MetadataRef;
use crate::Visibility;
use crate::optimizer::ir::SExpr;
use crate::plans::Aggregate;
use crate::plans::AggregateFunction;
use crate::plans::BoundColumnRef;
use crate::plans::CastExpr;
use crate::plans::ConstantExpr;
use crate::plans::EvalScalar;
use crate::plans::FunctionCall;
use crate::plans::GroupingSets;
use crate::plans::MAX_GROUPING_KEYS;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;

/// The grouping-set branches of an aggregate with two or more distinct key sets.
struct Branches {
    grouping_id: BoundColumnRef,
    /// `_grouping_id` of each distinct key set.
    set_ids: Vec<u32>,
    /// Nullable key of each extra column, aligned with `extra_cols`.
    keys: Vec<BoundColumnRef>,
}

impl Branches {
    fn is_set(&self, set_idx: usize) -> Result<ScalarExpr> {
        call("eq", vec![
            column(&self.grouping_id),
            literal(Scalar::Number(NumberScalar::UInt32(self.set_ids[set_idx]))),
        ])
    }

    /// The nullable key of an extra column, or `col` itself for a group key.
    fn key<'b>(
        &'b self,
        extra_cols: &[&BoundColumnRef],
        col: &'b BoundColumnRef,
    ) -> &'b BoundColumnRef {
        extra_cols
            .iter()
            .position(|c| c.column.index == col.column.index)
            .map_or(col, |i| &self.keys[i])
    }
}

/// Returns `None` if the grouping sets need more keys than `MAX_GROUPING_KEYS`.
pub(super) fn build_split_plan(
    agg: &Aggregate,
    classified: ClassifiedAggregate<'_>,
    mut child: Arc<SExpr>,
    metadata: &MetadataRef,
) -> Result<Option<SExpr>> {
    let mut inner = Aggregate {
        group_items: agg.group_items.clone(),
        ..Default::default()
    };
    let mut branches = None;
    if classified.distinct_sets.len() == 1 {
        inner
            .group_items
            .extend(classified.extra_cols.iter().map(|col| item_of(col)));
    } else {
        let Some((bottom, b)) = expand_keys(agg, &classified, &mut inner, metadata)? else {
            return Ok(None);
        };
        child = Arc::new(SExpr::create_unary(Arc::new(bottom.into()), child));
        branches = Some(b);
    }

    let u64_ty = DataType::Number(NumberDataType::UInt64);
    let mut mid = Vec::new();
    let mut outer_aggs = Vec::with_capacity(classified.items.len());
    for item in classified.items {
        let (index, func) = match item {
            SplitItem::Distinct(dc) => {
                let nullable: Vec<&BoundColumnRef> = dc
                    .args
                    .iter()
                    .copied()
                    .filter(|col| col.column.data_type.is_nullable())
                    .collect();
                let (name, arg) = match (&branches, dc.args.as_slice(), &nullable[..]) {
                    // `count` skips the NULL of its only nullable argument.
                    (None, [col], _) | (None, _, [col]) => ("count", Some((*col).clone())),
                    (None, _, []) => ("count", None),
                    // Count the deduplicated rows of this branch with no NULL argument.
                    _ => {
                        let branch = branches.as_ref().map(|b| b.is_set(dc.set_idx));
                        // Only an originally nullable key can be NULL on its own branch.
                        let not_nulls = nullable.iter().map(|&col| {
                            let key = match &branches {
                                Some(b) => b.key(&classified.extra_cols, col),
                                None => col,
                            };
                            call("is_not_null", vec![column(key)])
                        });
                        let flag = call("if", vec![
                            and_all(branch.into_iter().chain(not_nulls))?,
                            literal(1u64.into()),
                            literal(0u64.into()),
                        ])?;
                        let name = format!("__split_distinct_hit_{}", dc.output_index);
                        let hit = eval_into(&mut mid, metadata, name, u64_ty.clone(), flag);
                        ("sum0", Some(hit))
                    }
                };
                let display_arg = arg.as_ref().map_or("", |c| c.column.column_name.as_str());
                (dc.output_index, AggregateFunction {
                    func_name: name.to_string(),
                    distinct: false,
                    params: vec![],
                    args: arg.iter().map(column).collect(),
                    return_type: Box::new(u64_ty.clone()),
                    sort_descs: vec![],
                    display_name: format!("{name}({display_arg})"),
                    ..dc.func.clone()
                })
            }
            SplitItem::Companion(comp) => {
                let partial_ty = comp.func.return_type.as_ref().clone();
                let partial = derive(
                    metadata,
                    format!(
                        "__split_distinct_{}_{}",
                        comp.func.func_name, comp.output_index
                    ),
                    partial_ty.clone(),
                );
                inner.aggregate_functions.push(ScalarItem {
                    scalar: comp.raw_scalar.clone(),
                    index: partial.column.index,
                });

                let masked_name = format!("__split_distinct_b0_{}", comp.output_index);
                let arg = match (&branches, comp.op) {
                    (Some(b), CompanionOp::Count | CompanionOp::Sum0) => {
                        let value = call("if", vec![
                            b.is_set(0)?,
                            column(&partial),
                            literal(0u64.into()),
                        ])?;
                        eval_into(&mut mid, metadata, masked_name, u64_ty.clone(), value)
                    }
                    (Some(b), CompanionOp::Sum) => {
                        let ty = partial_ty.wrap_nullable();
                        let value = call("if", vec![
                            b.is_set(0)?,
                            to_nullable(column(&partial), &partial_ty),
                            cast(literal(Scalar::Null), ty.clone()),
                        ])?;
                        eval_into(&mut mid, metadata, masked_name, ty, value)
                    }
                    _ => partial.clone(),
                };
                let name = comp.op.outer_func_name();
                (comp.output_index, AggregateFunction {
                    func_name: name.to_string(),
                    args: vec![column(&arg)],
                    display_name: format!("{name}({})", partial.column.column_name),
                    ..comp.func.clone()
                })
            }
        };
        outer_aggs.push(ScalarItem {
            scalar: ScalarExpr::AggregateFunction(func),
            index,
        });
    }

    let mut plan = SExpr::create_unary(Arc::new(inner.into()), child);
    if !mid.is_empty() {
        plan = SExpr::create_unary(Arc::new(EvalScalar { items: mid }.into()), Arc::new(plan));
    }
    let outer = Aggregate {
        aggregate_functions: outer_aggs,
        ..agg.clone()
    };
    Ok(Some(SExpr::create_unary(
        Arc::new(outer.into()),
        Arc::new(plan),
    )))
}

/// Groups `inner` by one grouping set `G ∪ D_s` per distinct key set, over a nullable key per
/// extra column that the returned `EvalScalar` projects.
fn expand_keys(
    agg: &Aggregate,
    classified: &ClassifiedAggregate<'_>,
    inner: &mut Aggregate,
    metadata: &MetadataRef,
) -> Result<Option<(EvalScalar, Branches)>> {
    let extra_cols = &classified.extra_cols;
    if agg.group_items.len() + extra_cols.len() > MAX_GROUPING_KEYS {
        return Ok(None);
    }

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
    // Keeps the grouping sets on `AggregateExpand` instead of a `UnionAll` of aggregates.
    inner.from_distinct = true;
    Ok(Some((EvalScalar { items: bottom }, Branches {
        grouping_id,
        set_ids,
        keys,
    })))
}

/// Derives a column computed by `scalar`, appended to `items`.
fn eval_into(
    items: &mut Vec<ScalarItem>,
    metadata: &MetadataRef,
    name: String,
    ty: DataType,
    scalar: ScalarExpr,
) -> BoundColumnRef {
    let col = derive(metadata, name, ty);
    items.push(ScalarItem {
        index: col.column.index,
        scalar,
    });
    col
}

fn derive(metadata: &MetadataRef, name: String, ty: DataType) -> BoundColumnRef {
    let index = metadata
        .write()
        .add_derived_column(name.clone(), ty.clone());
    BoundColumnRef {
        span: None,
        column: ColumnBindingBuilder::new(name, index, Box::new(ty), Visibility::Visible).build(),
    }
}

fn item_of(col: &BoundColumnRef) -> ScalarItem {
    ScalarItem {
        index: col.column.index,
        scalar: column(col),
    }
}

fn column(col: &BoundColumnRef) -> ScalarExpr {
    ScalarExpr::BoundColumnRef(col.clone())
}

fn literal(value: Scalar) -> ScalarExpr {
    ScalarExpr::ConstantExpr(ConstantExpr { span: None, value })
}

fn call(name: &str, args: Vec<ScalarExpr>) -> Result<ScalarExpr> {
    Ok(ScalarExpr::FunctionCall(FunctionCall::new(
        None,
        name,
        vec![],
        args,
    )?))
}

/// Left-deep `and` of non-empty `conds`.
fn and_all(conds: impl IntoIterator<Item = Result<ScalarExpr>>) -> Result<ScalarExpr> {
    let mut conds = conds.into_iter();
    let first = conds.next().expect("non-empty conditions")?;
    conds.try_fold(first, |acc, cond| call("and", vec![acc, cond?]))
}

fn cast(expr: ScalarExpr, ty: DataType) -> ScalarExpr {
    ScalarExpr::CastExpr(CastExpr {
        span: None,
        is_try: false,
        argument: Box::new(expr),
        target_type: Box::new(ty),
    })
}

fn to_nullable(expr: ScalarExpr, ty: &DataType) -> ScalarExpr {
    if ty.is_nullable_or_null() {
        expr
    } else {
        cast(expr, ty.wrap_nullable())
    }
}
