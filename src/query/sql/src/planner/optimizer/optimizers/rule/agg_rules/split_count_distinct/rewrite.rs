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
//!         └── [EvalScalar: one nullable symbol per key]
//! ```
//!
//! With one distinct key set `D`, the inner aggregate groups by `G ∪ D` directly. With two or
//! more sets, it groups by one grouping set `G ∪ D_s` per set (`AggregateExpand`) over dedicated
//! nullable key symbols, so companions keep reading untouched input columns (the
//! `check_grouping_sets_inputs` invariant). Every input row then appears once per branch, so
//! distinct calls count only rows of their own branch, `MIN`/`MAX` roll up all branches by
//! idempotence, and `COUNT`/`SUM0`/`SUM` roll up only the first branch.

use std::collections::HashMap;
use std::collections::HashSet;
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
use crate::Symbol;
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
    /// Dedicated nullable symbol of each rolled-up key, by original symbol.
    keys: HashMap<Symbol, BoundColumnRef>,
}

impl Branches {
    fn is_set(&self, set_idx: usize) -> Result<ScalarExpr> {
        call("eq", vec![
            column(&self.grouping_id),
            literal(Scalar::Number(NumberScalar::UInt32(self.set_ids[set_idx]))),
        ])
    }
}

/// Returns `None` if the grouping sets need more keys than `MAX_GROUPING_KEYS`.
pub(super) fn build_split_plan(
    agg: &Aggregate,
    classified: ClassifiedAggregate<'_>,
    mut child: Arc<SExpr>,
    metadata: &MetadataRef,
) -> Result<Option<SExpr>> {
    let mut inner_group_items = agg.group_items.clone();
    let mut grouping_sets = None;
    let mut branches = None;
    if classified.distinct_sets.len() == 1 {
        inner_group_items.extend(classified.distinct_sets[0].iter().map(|col| item_of(col)));
    } else {
        let Some(expansion) = expand_keys(agg, &classified, metadata)? else {
            return Ok(None);
        };
        child = Arc::new(SExpr::create_unary(
            Arc::new(expansion.bottom.into()),
            child,
        ));
        inner_group_items = expansion.group_items;
        grouping_sets = Some(expansion.grouping_sets);
        branches = Some(expansion.branches);
    }

    let u64_ty = DataType::Number(NumberDataType::UInt64);
    let mut mid = MidEval::new(&agg.group_items);
    let mut inner_aggs = Vec::new();
    let mut outer_aggs = Vec::with_capacity(classified.items.len());
    for item in classified.items {
        match item {
            SplitItem::Distinct(dc) => {
                let nullable: Vec<&BoundColumnRef> = dc
                    .args
                    .iter()
                    .copied()
                    .filter(|col| col.column.data_type.is_nullable())
                    .collect();
                let (name, args, display) = match (&branches, dc.args.as_slice(), &nullable[..]) {
                    // `count` skips the NULL of its only nullable argument.
                    (None, [col], _) | (None, _, [col]) => (
                        "count",
                        vec![mid.pass(col)],
                        format!("count({})", col.column.column_name),
                    ),
                    (None, _, []) => ("count", vec![], "count()".to_string()),
                    // Count the deduplicated rows of this branch with no NULL argument.
                    _ => {
                        let mut conds = Vec::with_capacity(nullable.len() + 1);
                        if let Some(b) = &branches {
                            conds.push(b.is_set(dc.set_idx)?);
                        }
                        for col in &nullable {
                            // Only an originally nullable key can be NULL on its own branch.
                            let key = branches
                                .as_ref()
                                .and_then(|b| b.keys.get(&col.column.index));
                            conds.push(call("is_not_null", vec![column(key.unwrap_or(*col))])?);
                        }
                        let hit = derive(
                            metadata,
                            format!("__split_distinct_hit_{}", dc.output_index),
                            u64_ty.clone(),
                        );
                        let flag = call("if", vec![
                            and_all(conds)?,
                            literal(1u64.into()),
                            literal(0u64.into()),
                        ])?;
                        let display = format!("sum0({})", hit.column.column_name);
                        ("sum0", vec![mid.compute(hit, flag)], display)
                    }
                };
                outer_aggs.push(ScalarItem {
                    scalar: ScalarExpr::AggregateFunction(AggregateFunction {
                        func_name: name.to_string(),
                        distinct: false,
                        params: vec![],
                        args,
                        return_type: Box::new(u64_ty.clone()),
                        sort_descs: vec![],
                        display_name: display,
                        ..dc.func.clone()
                    }),
                    index: dc.output_index,
                });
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
                inner_aggs.push(ScalarItem {
                    scalar: comp.raw_scalar.clone(),
                    index: partial.column.index,
                });

                let masked_name = format!("__split_distinct_b0_{}", comp.output_index);
                let arg = match (&branches, comp.op) {
                    (Some(b), CompanionOp::Count | CompanionOp::Sum0) => {
                        let masked = derive(metadata, masked_name, u64_ty.clone());
                        let value = call("if", vec![
                            b.is_set(0)?,
                            column(&partial),
                            literal(0u64.into()),
                        ])?;
                        mid.compute(masked, value)
                    }
                    (Some(b), CompanionOp::Sum) => {
                        let nullable_ty = partial_ty.wrap_nullable();
                        let masked = derive(metadata, masked_name, nullable_ty.clone());
                        let value = call("if", vec![
                            b.is_set(0)?,
                            to_nullable(column(&partial), &partial_ty),
                            cast(literal(Scalar::Null), nullable_ty),
                        ])?;
                        mid.compute(masked, value)
                    }
                    _ => mid.pass(&partial),
                };
                let outer_name = comp.op.outer_func_name();
                outer_aggs.push(ScalarItem {
                    scalar: ScalarExpr::AggregateFunction(AggregateFunction {
                        func_name: outer_name.to_string(),
                        args: vec![arg],
                        display_name: format!("{outer_name}({})", partial.column.column_name),
                        ..comp.func.clone()
                    }),
                    index: comp.output_index,
                });
            }
        }
    }

    let inner = Aggregate {
        group_items: inner_group_items,
        aggregate_functions: inner_aggs,
        // Keeps the grouping sets on `AggregateExpand` instead of a `UnionAll` of aggregates.
        from_distinct: grouping_sets.is_some(),
        grouping_sets,
        ..Default::default()
    };
    let mut inner = SExpr::create_unary(Arc::new(inner.into()), child);
    if mid.computes {
        inner = SExpr::create_unary(
            Arc::new(EvalScalar { items: mid.items }.into()),
            Arc::new(inner),
        );
    }
    let outer = Aggregate {
        group_items: agg.group_items.clone(),
        aggregate_functions: outer_aggs,
        from_distinct: agg.from_distinct,
        rank_limit: agg.rank_limit.clone(),
        grouping_sets: agg.grouping_sets.clone(),
        adaptive_topk_count: agg.adaptive_topk_count,
    };
    Ok(Some(SExpr::create_unary(
        Arc::new(outer.into()),
        Arc::new(inner),
    )))
}

struct Expansion {
    /// Passes `G` and companion inputs through and projects the nullable keys.
    bottom: EvalScalar,
    /// `G`, the nullable keys, then `_grouping_id`.
    group_items: Vec<ScalarItem>,
    grouping_sets: GroupingSets,
    branches: Branches,
}

/// Plans one grouping set `G ∪ D_s` per distinct key set over dedicated nullable keys.
fn expand_keys(
    agg: &Aggregate,
    classified: &ClassifiedAggregate<'_>,
    metadata: &MetadataRef,
) -> Result<Option<Expansion>> {
    let mut seen = HashSet::new();
    let extra_cols: Vec<&BoundColumnRef> = classified
        .distinct_sets
        .iter()
        .flatten()
        .copied()
        .filter(|col| seen.insert(col.column.index))
        .collect();
    if agg.group_items.len() + extra_cols.len() > MAX_GROUPING_KEYS {
        return Ok(None);
    }

    let mut bottom = MidEval::new(&agg.group_items);
    for item in &classified.items {
        if let SplitItem::Companion(comp) = item {
            for arg in &comp.func.args {
                let ScalarExpr::BoundColumnRef(col) = arg else {
                    return Ok(None);
                };
                bottom.pass(col);
            }
        }
    }

    let mut group_items = agg.group_items.clone();
    let mut keys = HashMap::with_capacity(extra_cols.len());
    for col in extra_cols {
        let ty = col.column.data_type.wrap_nullable();
        let key = derive(
            metadata,
            format!(
                "__distinct_key_{}_{}",
                col.column.column_name, col.column.index
            ),
            ty,
        );
        bottom.compute(key.clone(), to_nullable(column(col), &col.column.data_type));
        group_items.push(item_of(&key));
        keys.insert(col.column.index, key);
    }
    let grouping_id = derive(
        metadata,
        "_grouping_id".to_string(),
        DataType::Number(NumberDataType::UInt32),
    );
    group_items.push(item_of(&grouping_id));

    let sets = classified
        .distinct_sets
        .iter()
        .map(|set| {
            let set_keys = set.iter().map(|col| keys[&col.column.index].column.index);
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
    let set_ids = grouping_sets.grouping_ids(group_items.iter().map(|item| item.index));
    Ok(Some(Expansion {
        bottom: EvalScalar {
            items: bottom.items,
        },
        group_items,
        grouping_sets,
        branches: Branches {
            grouping_id,
            set_ids,
            keys,
        },
    }))
}

/// Items of an `EvalScalar` that passes columns through and computes derived ones.
struct MidEval {
    items: Vec<ScalarItem>,
    seen: HashSet<Symbol>,
    /// Whether any item computes a derived column, so the `EvalScalar` is needed.
    computes: bool,
}

impl MidEval {
    fn new(group_items: &[ScalarItem]) -> Self {
        let mut eval = MidEval {
            items: Vec::new(),
            seen: HashSet::new(),
            computes: false,
        };
        for item in group_items {
            if eval.seen.insert(item.index) {
                eval.items.push(item.clone());
            }
        }
        eval
    }

    fn pass(&mut self, col: &BoundColumnRef) -> ScalarExpr {
        if self.seen.insert(col.column.index) {
            self.items.push(item_of(col));
        }
        column(col)
    }

    fn compute(&mut self, col: BoundColumnRef, scalar: ScalarExpr) -> ScalarExpr {
        self.seen.insert(col.column.index);
        self.items.push(ScalarItem {
            index: col.column.index,
            scalar,
        });
        self.computes = true;
        ScalarExpr::BoundColumnRef(col)
    }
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
fn and_all(conds: Vec<ScalarExpr>) -> Result<ScalarExpr> {
    let mut conds = conds.into_iter();
    let first = conds.next().expect("non-empty conditions");
    conds.try_fold(first, |acc, cond| call("and", vec![acc, cond]))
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
