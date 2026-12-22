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

/// Builds the distributed `GroupingSets` (`AggregateExpand`) deduplication plan when an aggregate
/// contains multiple `COUNT(DISTINCT ...)` calls over two or more distinct column sets.
///
/// Each distinct key set `D_s` becomes one grouping set `G ∪ D_s` over dedicated nullable derived
/// symbols (preserving the `check_grouping_sets_inputs` invariant so companion aggregates read
/// untouched pre-expand columns). Companion `MIN`/`MAX` roll up directly by idempotence, while
/// `COUNT`/`SUM0`/`SUM` mask to the first grouping set (`_grouping_id == gid_0`), which partitions
/// every input row once.
pub(super) fn build_multi_set_plan(
    agg: &Aggregate,
    classified: ClassifiedAggregate<'_>,
    child: Arc<SExpr>,
    metadata: &MetadataRef,
) -> Result<Option<SExpr>> {
    let mut all_extra_cols: Vec<&BoundColumnRef> = Vec::new();
    let mut seen_extra: HashSet<Symbol> = HashSet::new();
    for set in &classified.distinct_sets {
        for col in set {
            if seen_extra.insert(col.column.index) {
                all_extra_cols.push(col);
            }
        }
    }

    if agg.group_items.len() + all_extra_cols.len() > MAX_GROUPING_KEYS {
        return Ok(None);
    }

    // 1. Bottom EvalScalar: pass through `G` and companion input columns, and project one
    //    dedicated nullable symbol per rolled-up distinct key.
    let mut bottom_items: Vec<ScalarItem> = Vec::new();
    let mut bottom_seen: HashSet<Symbol> = HashSet::new();
    for group_item in &agg.group_items {
        if bottom_seen.insert(group_item.index) {
            bottom_items.push(group_item.clone());
        }
    }
    for item in &classified.items {
        if let SplitItem::Companion(comp) = item {
            for arg in &comp.func.args {
                if let ScalarExpr::BoundColumnRef(col) = arg
                    && bottom_seen.insert(col.column.index)
                {
                    bottom_items.push(ScalarItem {
                        index: col.column.index,
                        scalar: arg.clone(),
                    });
                }
            }
        }
    }

    let mut extra_derived: HashMap<Symbol, BoundColumnRef> =
        HashMap::with_capacity(all_extra_cols.len());
    for col in &all_extra_cols {
        let nullable_ty = col.column.data_type.wrap_nullable();
        let name = format!(
            "__distinct_key_{}_{}",
            col.column.column_name, col.column.index
        );
        let sym = metadata
            .write()
            .add_derived_column(name.clone(), nullable_ty.clone());
        let proj_scalar = if col.column.data_type.is_nullable_or_null() {
            ScalarExpr::BoundColumnRef((*col).clone())
        } else {
            ScalarExpr::CastExpr(CastExpr {
                span: None,
                is_try: false,
                argument: Box::new(ScalarExpr::BoundColumnRef((*col).clone())),
                target_type: Box::new(nullable_ty.clone()),
            })
        };
        bottom_items.push(ScalarItem {
            index: sym,
            scalar: proj_scalar,
        });
        let derived_ref = BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                name,
                sym,
                Box::new(nullable_ty),
                Visibility::Visible,
            )
            .build(),
        };
        extra_derived.insert(col.column.index, derived_ref);
    }

    // 2. Inner Aggregate with `GroupingSets` (`from_distinct: true` keeps it on `AggregateExpand`
    //    instead of expanding into a `MaterializedCTE + UnionAll` graph).
    let u32_ty = DataType::Number(NumberDataType::UInt32);
    let u64_ty = DataType::Number(NumberDataType::UInt64);
    let gid_sym = metadata
        .write()
        .add_derived_column("_grouping_id".to_string(), u32_ty.clone());
    let gid_ref = BoundColumnRef {
        span: None,
        column: ColumnBindingBuilder::new(
            "_grouping_id".to_string(),
            gid_sym,
            Box::new(u32_ty),
            Visibility::Visible,
        )
        .build(),
    };

    let mut inner_group_items = agg.group_items.clone();
    for col in &all_extra_cols {
        let derived_ref = &extra_derived[&col.column.index];
        inner_group_items.push(ScalarItem {
            index: derived_ref.column.index,
            scalar: ScalarExpr::BoundColumnRef(derived_ref.clone()),
        });
    }
    inner_group_items.push(ScalarItem {
        index: gid_sym,
        scalar: ScalarExpr::BoundColumnRef(gid_ref.clone()),
    });

    let base_group_syms: Vec<Symbol> = agg.group_items.iter().map(|g| g.index).collect();
    let sets: Vec<Vec<Symbol>> = classified
        .distinct_sets
        .iter()
        .map(|set_cols| {
            let mut s = base_group_syms.clone();
            s.extend(
                set_cols
                    .iter()
                    .map(|col| extra_derived[&col.column.index].column.index),
            );
            s
        })
        .collect();
    let grouping_sets = GroupingSets {
        grouping_id_index: gid_sym,
        sets,
    };
    let set_gids = grouping_sets.grouping_ids(inner_group_items.iter().map(|item| item.index));

    let mut inner_aggs = Vec::new();
    let mut mid_items: Vec<ScalarItem> = agg.group_items.clone();
    let mut mid_seen: HashSet<Symbol> = agg.group_items.iter().map(|g| g.index).collect();
    let mut outer_aggs = Vec::with_capacity(classified.items.len());

    let gid_eq = |gid_value: u32| -> Result<ScalarExpr> {
        Ok(ScalarExpr::FunctionCall(FunctionCall::new(
            None,
            "eq".to_string(),
            vec![],
            vec![
                ScalarExpr::BoundColumnRef(gid_ref.clone()),
                ScalarExpr::ConstantExpr(ConstantExpr {
                    span: None,
                    value: Scalar::Number(NumberScalar::UInt32(gid_value)),
                }),
            ],
        )?))
    };

    for item in classified.items {
        match item {
            SplitItem::Distinct(call) => {
                let mut pred = gid_eq(set_gids[call.set_idx])?;
                for arg in &call.args {
                    // Only originally nullable arguments can be NULL on their own branch `set_idx`;
                    // non-nullable arguments stay non-null on their active branch.
                    if arg.column.data_type.is_nullable() {
                        let check_ref = match extra_derived.get(&arg.column.index) {
                            Some(derived) => ScalarExpr::BoundColumnRef(derived.clone()),
                            None => ScalarExpr::BoundColumnRef((*arg).clone()),
                        };
                        let not_null = ScalarExpr::FunctionCall(FunctionCall::new(
                            None,
                            "is_not_null".to_string(),
                            vec![],
                            vec![check_ref],
                        )?);
                        pred = ScalarExpr::FunctionCall(FunctionCall::new(
                            None,
                            "and".to_string(),
                            vec![],
                            vec![pred, not_null],
                        )?);
                    }
                }

                let hit_expr = ScalarExpr::FunctionCall(FunctionCall::new(
                    None,
                    "if".to_string(),
                    vec![],
                    vec![
                        pred,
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
                let hit_alias = format!("__split_distinct_hit_{}", call.output_index);
                let hit_sym = metadata
                    .write()
                    .add_derived_column(hit_alias.clone(), u64_ty.clone());
                mid_seen.insert(hit_sym);
                mid_items.push(ScalarItem {
                    index: hit_sym,
                    scalar: hit_expr,
                });
                let hit_ref = ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        hit_alias.clone(),
                        hit_sym,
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
            SplitItem::Companion(comp) => {
                let outer_func_name = comp.op.outer_func_name();
                let inner_type = comp.func.return_type.as_ref().clone();
                let inner_alias = format!(
                    "__split_distinct_{}_{}",
                    comp.func.func_name, comp.output_index
                );
                let inner_sym = metadata
                    .write()
                    .add_derived_column(inner_alias.clone(), inner_type.clone());
                inner_aggs.push(ScalarItem {
                    scalar: comp.raw_scalar.clone(),
                    index: inner_sym,
                });
                let inner_ref = ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        inner_alias.clone(),
                        inner_sym,
                        Box::new(inner_type.clone()),
                        Visibility::Visible,
                    )
                    .build(),
                });

                let outer_arg = match comp.op {
                    CompanionOp::Min | CompanionOp::Max => {
                        if mid_seen.insert(inner_sym) {
                            mid_items.push(ScalarItem {
                                index: inner_sym,
                                scalar: inner_ref.clone(),
                            });
                        }
                        inner_ref
                    }
                    CompanionOp::Count | CompanionOp::Sum0 => {
                        let eq0 = gid_eq(set_gids[0])?;
                        let masked = ScalarExpr::FunctionCall(FunctionCall::new(
                            None,
                            "if".to_string(),
                            vec![],
                            vec![
                                eq0,
                                inner_ref,
                                ScalarExpr::ConstantExpr(ConstantExpr {
                                    span: None,
                                    value: 0u64.into(),
                                }),
                            ],
                        )?);
                        let masked_alias = format!("__split_distinct_b0_{}", comp.output_index);
                        let masked_sym = metadata
                            .write()
                            .add_derived_column(masked_alias.clone(), u64_ty.clone());
                        mid_seen.insert(masked_sym);
                        mid_items.push(ScalarItem {
                            index: masked_sym,
                            scalar: masked,
                        });
                        ScalarExpr::BoundColumnRef(BoundColumnRef {
                            span: None,
                            column: ColumnBindingBuilder::new(
                                masked_alias,
                                masked_sym,
                                Box::new(u64_ty.clone()),
                                Visibility::Visible,
                            )
                            .build(),
                        })
                    }
                    CompanionOp::Sum => {
                        let eq0 = gid_eq(set_gids[0])?;
                        let nullable_ty = inner_type.wrap_nullable();
                        let then_expr = if inner_type.is_nullable() {
                            inner_ref
                        } else {
                            ScalarExpr::CastExpr(CastExpr {
                                span: None,
                                is_try: false,
                                argument: Box::new(inner_ref),
                                target_type: Box::new(nullable_ty.clone()),
                            })
                        };
                        let null_else = ScalarExpr::CastExpr(CastExpr {
                            span: None,
                            is_try: false,
                            argument: Box::new(ScalarExpr::ConstantExpr(ConstantExpr {
                                span: None,
                                value: Scalar::Null,
                            })),
                            target_type: Box::new(nullable_ty.clone()),
                        });
                        let masked = ScalarExpr::FunctionCall(FunctionCall::new(
                            None,
                            "if".to_string(),
                            vec![],
                            vec![eq0, then_expr, null_else],
                        )?);
                        let masked_alias = format!("__split_distinct_b0_{}", comp.output_index);
                        let masked_sym = metadata
                            .write()
                            .add_derived_column(masked_alias.clone(), nullable_ty.clone());
                        mid_seen.insert(masked_sym);
                        mid_items.push(ScalarItem {
                            index: masked_sym,
                            scalar: masked,
                        });
                        ScalarExpr::BoundColumnRef(BoundColumnRef {
                            span: None,
                            column: ColumnBindingBuilder::new(
                                masked_alias,
                                masked_sym,
                                Box::new(nullable_ty),
                                Visibility::Visible,
                            )
                            .build(),
                        })
                    }
                };

                outer_aggs.push(ScalarItem {
                    scalar: ScalarExpr::AggregateFunction(AggregateFunction {
                        func_name: outer_func_name.to_string(),
                        args: vec![outer_arg],
                        display_name: format!("{outer_func_name}({inner_alias})"),
                        ..comp.func.clone()
                    }),
                    index: comp.output_index,
                });
            }
        }
    }

    let bottom_eval = SExpr::create_unary(
        Arc::new(
            EvalScalar {
                items: bottom_items,
            }
            .into(),
        ),
        child,
    );
    let inner_agg = Aggregate {
        group_items: inner_group_items,
        aggregate_functions: inner_aggs,
        from_distinct: true,
        grouping_sets: Some(grouping_sets),
        ..Default::default()
    };
    let inner_sexpr = SExpr::create_unary(Arc::new(inner_agg.into()), Arc::new(bottom_eval));
    let mid_eval = SExpr::create_unary(
        Arc::new(EvalScalar { items: mid_items }.into()),
        Arc::new(inner_sexpr),
    );
    let outer_agg = Aggregate {
        group_items: agg.group_items.clone(),
        aggregate_functions: outer_aggs,
        from_distinct: agg.from_distinct,
        rank_limit: agg.rank_limit.clone(),
        grouping_sets: agg.grouping_sets.clone(),
        adaptive_topk_count: agg.adaptive_topk_count,
    };
    Ok(Some(SExpr::create_unary(
        Arc::new(outer_agg.into()),
        Arc::new(mid_eval),
    )))
}
