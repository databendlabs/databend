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
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::FunctionContext;

use crate::IndexType;
use crate::MetadataRef;
use crate::Symbol;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::ConstantExpr;
use crate::plans::EvalScalar;
use crate::plans::Filter;
use crate::plans::FunctionCall;
use crate::plans::Join;
use crate::plans::JoinType;
use crate::plans::RelOp;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;

/// Eliminate a join whose input on one side is a chain of deterministic constant `EvalScalar`
/// projections over a single-row `DummyTableScan`.
pub struct RuleEliminateConstantJoin {
    id: RuleID,
    matchers: Vec<Matcher>,
    metadata: MetadataRef,
    func_ctx: FunctionContext,
}

impl RuleEliminateConstantJoin {
    pub fn new(metadata: MetadataRef, func_ctx: FunctionContext) -> Self {
        Self {
            id: RuleID::EliminateConstantJoin,
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Join,
                children: vec![Matcher::Leaf, Matcher::Leaf],
            }],
            metadata,
            func_ctx,
        }
    }
}

impl Rule for RuleEliminateConstantJoin {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let join: Join = s_expr.plan().clone().try_into()?;
        if join.is_lateral
            || join.build_side_cache_info.is_some()
            || join.spatial_join.is_some()
            || !join.runtime_filters.is_empty()
        {
            return Ok(());
        }

        let has_conds = !join.equi_conditions.is_empty() || !join.non_equi_conditions.is_empty();
        let (allow_left, allow_right, apply_conds, wrap_nullable) = match join.join_type {
            JoinType::Cross | JoinType::Inner => (true, true, true, false),
            JoinType::Left | JoinType::LeftSingle if join.single_to_inner.is_some() => {
                (false, true, true, true)
            }
            JoinType::Left | JoinType::LeftSingle if !has_conds => (false, true, false, true),
            JoinType::Right | JoinType::RightSingle if join.single_to_inner.is_some() => {
                (true, false, true, true)
            }
            JoinType::Right | JoinType::RightSingle if !has_conds => (true, false, false, true),
            _ => return Ok(()),
        };
        if apply_conds && join.has_null_equi_condition() {
            return Ok(());
        }

        let (left, right) = (s_expr.child(0)?, s_expr.child(1)?);
        for (enabled, constant_side, surviving_side) in
            [(allow_right, right, left), (allow_left, left, right)]
        {
            if !enabled {
                continue;
            }
            let Some((items, source_tables)) =
                extract_constant_dummy_row(constant_side, &self.func_ctx, wrap_nullable)?
            else {
                continue;
            };
            if !source_tables.is_empty() {
                self.metadata
                    .write()
                    .add_folded_source_tables(&source_tables);
            }

            let mut plan = surviving_side.clone();
            if !items.is_empty() {
                plan = SExpr::create_unary(Arc::new(EvalScalar { items }.into()), Arc::new(plan));
            }
            if apply_conds && has_conds {
                let mut predicates =
                    Vec::with_capacity(join.equi_conditions.len() + join.non_equi_conditions.len());
                for cond in &join.equi_conditions {
                    predicates.push(
                        FunctionCall::new(None, "eq", vec![], vec![
                            cond.left.clone(),
                            cond.right.clone(),
                        ])?
                        .into(),
                    );
                }
                predicates.extend(join.non_equi_conditions.iter().cloned());
                plan = SExpr::create_unary(Arc::new(Filter { predicates }.into()), Arc::new(plan));
            }
            state.add_result(plan);
            return Ok(());
        }
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

fn extract_constant_dummy_row(
    side: &SExpr,
    func_ctx: &FunctionContext,
    wrap_nullable: bool,
) -> Result<Option<(Vec<ScalarItem>, Vec<IndexType>)>> {
    let mut layers = Vec::new();
    let mut current = side;
    while let RelOperator::EvalScalar(eval) = current.plan() {
        layers.push(eval);
        current = current.child(0)?;
    }
    let RelOperator::DummyTableScan(dummy) = current.plan() else {
        return Ok(None);
    };

    let mut env: HashMap<Symbol, ScalarExpr> = HashMap::new();
    let mut items: Vec<ScalarItem> = Vec::new();
    for eval in layers.into_iter().rev() {
        let mut next_env = env.clone();
        for item in &eval.items {
            let mut expr = item.scalar.clone();
            for (&symbol, constant) in &env {
                expr.replace_column_with_scalar(symbol, constant)?;
            }
            if !expr.used_columns().is_empty()
                || expr.has_subquery()
                || expr.depends_on_other_rows()
                || !expr.is_deterministic()
            {
                return Ok(None);
            }
            let Some((value, folded_type)) = expr.constant_value(func_ctx) else {
                return Ok(None);
            };
            if folded_type.remove_nullable() != item.scalar.data_type().remove_nullable() {
                return Ok(None);
            }
            let target_type = if wrap_nullable {
                folded_type.wrap_nullable()
            } else {
                folded_type
            };
            let folded = ScalarExpr::TypedConstantExpr(
                ConstantExpr {
                    span: item.scalar.span(),
                    value,
                },
                target_type,
            );
            next_env.insert(item.index, folded.clone());
            if let Some(existing) = items.iter_mut().find(|entry| entry.index == item.index) {
                existing.scalar = folded;
            } else {
                items.push(ScalarItem {
                    scalar: folded,
                    index: item.index,
                });
            }
        }
        env = next_env;
    }

    Ok(Some((items, dummy.source_table_indexes.clone())))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use databend_common_exception::Result;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::Metadata;
    use crate::Visibility;
    use crate::plans::BoundColumnRef;
    use crate::plans::DummyTableScan;
    use crate::plans::JoinEquiCondition;
    use crate::plans::JoinRuntimeFilter;
    use crate::plans::RuntimeFilterOp;

    fn int64_type() -> DataType {
        DataType::Number(NumberDataType::Int64)
    }

    fn col_ref(name: &str, sym: usize, ty: DataType) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                name.to_string(),
                Symbol::new(sym),
                Box::new(ty),
                Visibility::Visible,
            )
            .build(),
        })
    }

    fn int64_const(v: i64) -> ScalarExpr {
        ScalarExpr::ConstantExpr(ConstantExpr {
            span: None,
            value: Scalar::Number(NumberScalar::Int64(v)),
        })
    }

    fn apply_rule(
        join: Join,
        left: SExpr,
        right: SExpr,
        metadata: &MetadataRef,
    ) -> Result<Option<SExpr>> {
        let rule = RuleEliminateConstantJoin::new(metadata.clone(), FunctionContext::default());
        let s_expr = SExpr::create_binary(Arc::new(join.into()), Arc::new(left), Arc::new(right));
        let mut state = TransformResult::new();
        rule.apply(&s_expr, &mut state)?;
        Ok(state.results().first().cloned())
    }

    #[test]
    fn test_composes_stacked_eval_scalar_casts_and_symbol_shadowing() -> Result<()> {
        let cast_10 = int64_const(10).unify_to_data_type(&int64_type().wrap_nullable());
        let inner = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: cast_10,
                        index: Symbol::new(1),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::with_source_tables(
                vec![4],
            ))),
        );
        let plus_5 = FunctionCall::new(None, "plus", vec![], vec![
            col_ref("c1", 1, int64_type().wrap_nullable()),
            int64_const(5),
        ])?
        .into();
        let outer = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![
                        ScalarItem {
                            scalar: plus_5,
                            index: Symbol::new(1),
                        },
                        ScalarItem {
                            scalar: col_ref("c1", 1, int64_type().wrap_nullable()),
                            index: Symbol::new(2),
                        },
                    ],
                }
                .into(),
            ),
            Arc::new(inner),
        );

        let (items, tables) =
            extract_constant_dummy_row(&outer, &FunctionContext::default(), false)?.unwrap();
        assert_eq!(tables, vec![4]);
        assert_eq!(items.len(), 2);
        assert_eq!(items[0], ScalarItem {
            scalar: ScalarExpr::TypedConstantExpr(
                ConstantExpr {
                    span: None,
                    value: Scalar::Number(NumberScalar::Int64(15)),
                },
                int64_type().wrap_nullable(),
            ),
            index: Symbol::new(1),
        });
        assert_eq!(items[1], ScalarItem {
            scalar: ScalarExpr::TypedConstantExpr(
                ConstantExpr {
                    span: None,
                    value: Scalar::Number(NumberScalar::Int64(10)),
                },
                int64_type().wrap_nullable(),
            ),
            index: Symbol::new(2),
        });
        Ok(())
    }

    #[test]
    fn test_same_layer_eval_scalar_does_not_read_sibling_item() -> Result<()> {
        let plan = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![
                        ScalarItem {
                            scalar: int64_const(10),
                            index: Symbol::new(1),
                        },
                        ScalarItem {
                            scalar: col_ref("c1", 1, int64_type()),
                            index: Symbol::new(2),
                        },
                    ],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::new())),
        );
        assert!(extract_constant_dummy_row(&plan, &FunctionContext::default(), false)?.is_none());
        Ok(())
    }

    #[test]
    fn test_rejects_unresolved_column_and_nondeterministic_scalar() -> Result<()> {
        let unresolved = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: col_ref("ext", 99, int64_type()),
                        index: Symbol::new(1),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::new())),
        );
        assert!(
            extract_constant_dummy_row(&unresolved, &FunctionContext::default(), false)?.is_none()
        );

        let nondet: ScalarExpr = FunctionCall::new(None, "rand", vec![], vec![])?.into();
        let volatile = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: nondet,
                        index: Symbol::new(1),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::new())),
        );
        assert!(
            extract_constant_dummy_row(&volatile, &FunctionContext::default(), false)?.is_none()
        );
        Ok(())
    }

    #[test]
    fn test_inner_join_eliminates_constant_right_side_and_records_folded_tables() -> Result<()> {
        let metadata = Metadata::default_ref();
        let left = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: col_ref("a", 0, int64_type()),
                        index: Symbol::new(0),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::new())),
        );
        let right = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: int64_const(42),
                        index: Symbol::new(1),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::with_source_tables(
                vec![2, 5],
            ))),
        );
        let gte: ScalarExpr = FunctionCall::new(None, "gte", vec![], vec![
            col_ref("a", 0, int64_type()),
            col_ref("b", 1, int64_type()),
        ])?
        .into();
        let join = Join {
            join_type: JoinType::Inner,
            equi_conditions: vec![JoinEquiCondition::new(
                col_ref("a", 0, int64_type()),
                col_ref("b", 1, int64_type()),
                false,
            )],
            non_equi_conditions: vec![gte],
            ..Default::default()
        };

        let rewritten = apply_rule(join, left, right, &metadata)?.expect("expected rewrite");
        let RelOperator::Filter(filter) = rewritten.plan() else {
            panic!("expected top Filter");
        };
        assert_eq!(filter.predicates.len(), 2);
        assert!(matches!(
            rewritten.child(0)?.plan(),
            RelOperator::EvalScalar(_)
        ));
        assert_eq!(
            *metadata.read().folded_source_table_indexes(),
            BTreeSet::from([2, 5])
        );
        Ok(())
    }

    #[test]
    fn test_cross_join_eliminates_constant_left_side() -> Result<()> {
        let metadata = Metadata::default_ref();
        let left = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: int64_const(7),
                        index: Symbol::new(1),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::with_source_tables(
                vec![3],
            ))),
        );
        let right = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: col_ref("r", 9, int64_type()),
                        index: Symbol::new(9),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::new())),
        );
        let join = Join {
            join_type: JoinType::Cross,
            ..Default::default()
        };

        let rewritten =
            apply_rule(join, left, right.clone(), &metadata)?.expect("expected rewrite");
        assert!(matches!(rewritten.plan(), RelOperator::EvalScalar(_)));
        assert_eq!(rewritten.child(0)?, &right);
        assert_eq!(
            *metadata.read().folded_source_table_indexes(),
            BTreeSet::from([3])
        );
        Ok(())
    }

    #[test]
    fn test_null_safe_equi_condition_is_not_eliminated() -> Result<()> {
        let metadata = Metadata::default_ref();
        let left = SExpr::create_leaf(DummyTableScan::new());
        let right = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: int64_const(1),
                        index: Symbol::new(1),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::with_source_tables(
                vec![1],
            ))),
        );
        let join = Join {
            join_type: JoinType::Inner,
            equi_conditions: vec![JoinEquiCondition::new(
                col_ref("a", 0, int64_type()),
                col_ref("b", 1, int64_type()),
                true,
            )],
            ..Default::default()
        };

        assert!(apply_rule(join, left, right, &metadata)?.is_none());
        assert!(metadata.read().folded_source_table_indexes().is_empty());
        Ok(())
    }

    #[test]
    fn test_left_single_with_single_to_inner_applies_filter_and_wraps_nullable() -> Result<()> {
        let metadata = Metadata::default_ref();
        let left = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: col_ref("a", 0, int64_type()),
                        index: Symbol::new(0),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::new())),
        );
        let right = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: int64_const(99),
                        index: Symbol::new(1),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::new())),
        );
        let cond: ScalarExpr = FunctionCall::new(None, "gte", vec![], vec![
            col_ref("a", 0, int64_type()),
            col_ref("b", 1, int64_type().wrap_nullable()),
        ])?
        .into();
        let join = Join {
            join_type: JoinType::LeftSingle,
            single_to_inner: Some(JoinType::LeftSingle),
            non_equi_conditions: vec![cond],
            ..Default::default()
        };

        let rewritten = apply_rule(join, left, right, &metadata)?.expect("expected rewrite");
        assert!(matches!(rewritten.plan(), RelOperator::Filter(_)));
        let RelOperator::EvalScalar(eval) = rewritten.child(0)?.plan() else {
            panic!("expected EvalScalar below Filter");
        };
        assert!(eval.items[0].scalar.data_type().is_nullable());
        Ok(())
    }

    #[test]
    fn test_outer_join_without_single_to_inner_requires_empty_conditions() -> Result<()> {
        let metadata = Metadata::default_ref();
        let left = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: col_ref("a", 0, int64_type()),
                        index: Symbol::new(0),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::new())),
        );
        let right = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: int64_const(17),
                        index: Symbol::new(1),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(DummyTableScan::new())),
        );

        let unconditional = Join {
            join_type: JoinType::LeftSingle,
            ..Default::default()
        };
        let rewritten = apply_rule(unconditional, left.clone(), right.clone(), &metadata)?
            .expect("expected rewrite");
        let RelOperator::EvalScalar(eval) = rewritten.plan() else {
            panic!("expected EvalScalar");
        };
        assert!(eval.items[0].scalar.data_type().is_nullable());

        let cond: ScalarExpr = FunctionCall::new(None, "eq", vec![], vec![
            col_ref("a", 0, int64_type()),
            col_ref("b", 1, int64_type()),
        ])?
        .into();
        let conditional_outer = Join {
            join_type: JoinType::Left,
            non_equi_conditions: vec![cond],
            ..Default::default()
        };
        assert!(apply_rule(conditional_outer, left, right, &metadata)?.is_none());
        Ok(())
    }

    #[test]
    fn test_lateral_runtime_filter_and_semi_joins_are_untouched() -> Result<()> {
        let metadata = Metadata::default_ref();
        let left = SExpr::create_leaf(DummyTableScan::new());
        let right = SExpr::create_leaf(DummyTableScan::new());

        let lateral = Join {
            join_type: JoinType::Cross,
            is_lateral: true,
            ..Default::default()
        };
        assert!(apply_rule(lateral, left.clone(), right.clone(), &metadata)?.is_none());

        let with_rf = Join {
            join_type: JoinType::Inner,
            runtime_filters: vec![JoinRuntimeFilter {
                id: 0,
                op: RuntimeFilterOp::Eq,
                probe_key: int64_const(1),
                build_key: int64_const(1),
            }],
            ..Default::default()
        };
        assert!(apply_rule(with_rf, left.clone(), right.clone(), &metadata)?.is_none());

        let semi = Join {
            join_type: JoinType::LeftSemi,
            ..Default::default()
        };
        assert!(apply_rule(semi, left, right, &metadata)?.is_none());
        Ok(())
    }
}
