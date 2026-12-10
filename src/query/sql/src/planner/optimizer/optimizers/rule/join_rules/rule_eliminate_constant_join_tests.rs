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
    assert!(extract_constant_dummy_row(&unresolved, &FunctionContext::default(), false)?.is_none());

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
    assert!(extract_constant_dummy_row(&volatile, &FunctionContext::default(), false)?.is_none());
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

    let rewritten = apply_rule(join, left, right.clone(), &metadata)?.expect("expected rewrite");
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
