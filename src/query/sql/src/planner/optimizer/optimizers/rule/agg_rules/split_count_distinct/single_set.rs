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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;

use super::classify::ClassifiedAggregate;
use super::classify::SplitItem;
use crate::ColumnBindingBuilder;
use crate::MetadataRef;
use crate::Symbol;
use crate::Visibility;
use crate::optimizer::ir::SExpr;
use crate::plans::Aggregate;
use crate::plans::AggregateFunction;
use crate::plans::BoundColumnRef;
use crate::plans::ConstantExpr;
use crate::plans::EvalScalar;
use crate::plans::FunctionCall;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;

/// Builds the two-stage deduplication plan when every `COUNT(DISTINCT ...)` call targets the same
/// set of extra non-group columns (`D \ G`).
///
/// Covers both single-column `COUNT(DISTINCT x)` (preserving the direct `Outer <- Inner` shape
/// matched by `CountDistinct`) and composite `COUNT(DISTINCT k_1, ..., k_m)` (including nullable
/// arguments and decomposable companion aggregates).
pub(super) fn build_single_set_plan(
    agg: &Aggregate,
    classified: ClassifiedAggregate<'_>,
    child: Arc<SExpr>,
    metadata: &MetadataRef,
) -> Result<SExpr> {
    let extra_cols = &classified.distinct_sets[0];
    let mut inner_group_items = agg.group_items.clone();
    for col in extra_cols {
        inner_group_items.push(ScalarItem {
            scalar: ScalarExpr::BoundColumnRef((*col).clone()),
            index: col.column.index,
        });
    }

    let needs_mid_eval = classified.items.iter().any(|item| match item {
        SplitItem::Distinct(call) => {
            call.args.len() >= 2
                && call
                    .args
                    .iter()
                    .filter(|col| col.column.data_type.is_nullable())
                    .count()
                    >= 2
        }
        SplitItem::Companion(_) => false,
    });

    let mut inner_aggs = Vec::new();
    let mut mid_items: Vec<ScalarItem> = Vec::new();
    let mut mid_seen: HashSet<Symbol> = HashSet::new();
    if needs_mid_eval {
        for group_item in &agg.group_items {
            if mid_seen.insert(group_item.index) {
                mid_items.push(group_item.clone());
            }
        }
    }

    let u64_ty = DataType::Number(NumberDataType::UInt64);
    let mut outer_aggs = Vec::with_capacity(classified.items.len());

    for item in classified.items {
        match item {
            SplitItem::Distinct(call) => {
                let nullable_args: Vec<&BoundColumnRef> = call
                    .args
                    .iter()
                    .copied()
                    .filter(|col| col.column.data_type.is_nullable())
                    .collect();

                if call.args.len() == 1 {
                    let col = call.args[0];
                    if needs_mid_eval && mid_seen.insert(col.column.index) {
                        mid_items.push(ScalarItem {
                            index: col.column.index,
                            scalar: ScalarExpr::BoundColumnRef(col.clone()),
                        });
                    }
                    outer_aggs.push(ScalarItem {
                        scalar: ScalarExpr::AggregateFunction(AggregateFunction {
                            func_name: "count".to_string(),
                            distinct: false,
                            params: vec![],
                            args: vec![ScalarExpr::BoundColumnRef(col.clone())],
                            sort_descs: vec![],
                            display_name: format!("count({})", col.column.column_name),
                            ..call.func.clone()
                        }),
                        index: call.output_index,
                    });
                } else if nullable_args.is_empty() {
                    outer_aggs.push(ScalarItem {
                        scalar: ScalarExpr::AggregateFunction(AggregateFunction {
                            func_name: "count".to_string(),
                            distinct: false,
                            params: vec![],
                            args: vec![],
                            sort_descs: vec![],
                            display_name: "count()".to_string(),
                            ..call.func.clone()
                        }),
                        index: call.output_index,
                    });
                } else if nullable_args.len() == 1 {
                    let ncol = nullable_args[0];
                    if needs_mid_eval && mid_seen.insert(ncol.column.index) {
                        mid_items.push(ScalarItem {
                            index: ncol.column.index,
                            scalar: ScalarExpr::BoundColumnRef(ncol.clone()),
                        });
                    }
                    outer_aggs.push(ScalarItem {
                        scalar: ScalarExpr::AggregateFunction(AggregateFunction {
                            func_name: "count".to_string(),
                            distinct: false,
                            params: vec![],
                            args: vec![ScalarExpr::BoundColumnRef(ncol.clone())],
                            sort_descs: vec![],
                            display_name: format!("count({})", ncol.column.column_name),
                            ..call.func.clone()
                        }),
                        index: call.output_index,
                    });
                } else {
                    let cond = all_not_null_predicate(&nullable_args)?;
                    let hit_expr = ScalarExpr::FunctionCall(FunctionCall::new(
                        None,
                        "if".to_string(),
                        vec![],
                        vec![
                            cond,
                            ScalarExpr::ConstantExpr(ConstantExpr {
                                span: None,
                                value: 1u64.into(),
                            }),
                            ScalarExpr::ConstantExpr(ConstantExpr {
                                span: None,
                                value: 0u64.into(),
                            }),
                        ],
                    )?);
                    let hit_alias = format!("__split_distinct_valid_{}", call.output_index);
                    let hit_index = metadata
                        .write()
                        .add_derived_column(hit_alias.clone(), u64_ty.clone());
                    mid_seen.insert(hit_index);
                    mid_items.push(ScalarItem {
                        index: hit_index,
                        scalar: hit_expr,
                    });
                    let hit_ref = ScalarExpr::BoundColumnRef(BoundColumnRef {
                        span: None,
                        column: ColumnBindingBuilder::new(
                            hit_alias.clone(),
                            hit_index,
                            Box::new(u64_ty.clone()),
                            Visibility::Visible,
                        )
                        .build(),
                    });
                    outer_aggs.push(ScalarItem {
                        scalar: ScalarExpr::AggregateFunction(AggregateFunction {
                            func_name: "sum0".to_string(),
                            distinct: false,
                            params: vec![],
                            args: vec![hit_ref],
                            return_type: Box::new(u64_ty.clone()),
                            sort_descs: vec![],
                            display_name: format!("sum0({hit_alias})"),
                            ..call.func.clone()
                        }),
                        index: call.output_index,
                    });
                }
            }
            SplitItem::Companion(comp) => {
                let outer_func_name = comp.op.outer_func_name();
                let inner_type = comp.func.return_type.as_ref().clone();
                let inner_alias = format!(
                    "__split_distinct_{}_{}",
                    comp.func.func_name, comp.output_index
                );
                let inner_index = metadata
                    .write()
                    .add_derived_column(inner_alias.clone(), inner_type.clone());
                inner_aggs.push(ScalarItem {
                    scalar: comp.raw_scalar.clone(),
                    index: inner_index,
                });
                let inner_ref = ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        inner_alias.clone(),
                        inner_index,
                        Box::new(inner_type),
                        Visibility::Visible,
                    )
                    .build(),
                });
                if needs_mid_eval && mid_seen.insert(inner_index) {
                    mid_items.push(ScalarItem {
                        index: inner_index,
                        scalar: inner_ref.clone(),
                    });
                }
                outer_aggs.push(ScalarItem {
                    scalar: ScalarExpr::AggregateFunction(AggregateFunction {
                        func_name: outer_func_name.to_string(),
                        args: vec![inner_ref],
                        display_name: format!("{outer_func_name}({inner_alias})"),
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
        ..Default::default()
    };
    let mut inner_sexpr = SExpr::create_unary(Arc::new(inner.into()), child);
    if needs_mid_eval {
        inner_sexpr = SExpr::create_unary(
            Arc::new(EvalScalar { items: mid_items }.into()),
            Arc::new(inner_sexpr),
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
    Ok(SExpr::create_unary(
        Arc::new(outer.into()),
        Arc::new(inner_sexpr),
    ))
}

pub(super) fn all_not_null_predicate(nullable_cols: &[&BoundColumnRef]) -> Result<ScalarExpr> {
    let mut iter = nullable_cols.iter();
    let first = iter.next().expect("non-empty nullable_cols");
    let mut pred = ScalarExpr::FunctionCall(FunctionCall::new(
        None,
        "is_not_null".to_string(),
        vec![],
        vec![ScalarExpr::BoundColumnRef((*first).clone())],
    )?);
    for col in iter {
        let next = ScalarExpr::FunctionCall(FunctionCall::new(
            None,
            "is_not_null".to_string(),
            vec![],
            vec![ScalarExpr::BoundColumnRef((*col).clone())],
        )?);
        pred = ScalarExpr::FunctionCall(FunctionCall::new(None, "and".to_string(), vec![], vec![
            pred, next,
        ])?);
    }
    Ok(pred)
}
