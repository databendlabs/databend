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
        let RelOperator::Join(join) = s_expr.plan() else {
            return Ok(());
        };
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
            JoinType::LeftSingle if join.single_to_inner.is_some() => (false, true, true, true),
            JoinType::Left | JoinType::LeftSingle if !has_conds => (false, true, false, true),
            JoinType::RightSingle if join.single_to_inner.is_some() => (true, false, true, true),
            JoinType::Right | JoinType::RightSingle if !has_conds => (true, false, false, true),
            _ => return Ok(()),
        };
        if apply_conds
            && !join
                .equi_conditions
                .iter()
                .all(|condition| condition.has_predicate_form())
        {
            return Ok(());
        }

        let (left, right) = (s_expr.left_child_arc(), s_expr.right_child_arc());
        for (enabled, constant_side, surviving_side) in
            [(allow_right, &right, &left), (allow_left, &left, &right)]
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
                plan = Arc::new(SExpr::create_unary(
                    Arc::new(EvalScalar { items }.into()),
                    plan,
                ));
            }
            if apply_conds && has_conds {
                let mut predicates =
                    Vec::with_capacity(join.equi_conditions.len() + join.non_equi_conditions.len());
                for cond in &join.equi_conditions {
                    predicates.extend(cond.to_predicate()?);
                }
                predicates.extend(join.non_equi_conditions.iter().cloned());
                plan = Arc::new(SExpr::create_unary(
                    Arc::new(Filter { predicates }.into()),
                    plan,
                ));
            }
            state.add_result(Arc::unwrap_or_clone(plan));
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

    use databend_common_expression::Scalar;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::Metadata;
    use crate::Visibility;
    use crate::binder::NullSafeEquality;
    use crate::plans::BoundColumnRef;
    use crate::plans::DummyTableScan;
    use crate::plans::FunctionCall;
    use crate::plans::Join;
    use crate::plans::JoinEquiCondition;
    use crate::plans::JoinRuntimeFilter;
    use crate::plans::RuntimeFilterOp;

    fn i64_ty() -> DataType {
        DataType::Number(NumberDataType::Int64)
    }

    fn col(sym: usize, ty: DataType) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                format!("c{sym}"),
                Symbol::new(sym),
                Box::new(ty),
                Visibility::Visible,
            )
            .build(),
        })
    }

    fn i64_lit(v: i64) -> ScalarExpr {
        ScalarExpr::ConstantExpr(ConstantExpr {
            span: None,
            value: Scalar::Number(NumberScalar::Int64(v)),
        })
    }

    fn eval(items: Vec<(usize, ScalarExpr)>, child: SExpr) -> SExpr {
        let items = items
            .into_iter()
            .map(|(i, scalar)| ScalarItem {
                scalar,
                index: Symbol::new(i),
            })
            .collect();
        SExpr::create_unary(Arc::new(EvalScalar { items }.into()), Arc::new(child))
    }

    fn apply(
        join: Join,
        left: SExpr,
        right: SExpr,
        metadata: &MetadataRef,
    ) -> Result<Option<SExpr>> {
        let rule = RuleEliminateConstantJoin::new(metadata.clone(), FunctionContext::default());
        let mut state = TransformResult::new();
        rule.apply(
            &SExpr::create_binary(Arc::new(join.into()), Arc::new(left), Arc::new(right)),
            &mut state,
        )?;
        Ok(state.results().first().cloned())
    }

    #[test]
    fn test_extract_constant_dummy_row_shadowing_isolation_and_guards() -> Result<()> {
        let ctx = FunctionContext::default();
        let n_i64 = i64_ty().wrap_nullable();
        // Stacked layers: inner defines #1 = CAST(10 AS Nullable(Int64)); outer shadows #1 = #1 + 5
        // while #2 still reads inner's #1 = 10.
        let inner = eval(
            vec![(1, i64_lit(10).unify_to_data_type(&n_i64))],
            SExpr::create_leaf(DummyTableScan::with_source_tables(vec![4])),
        );
        let plus_5: ScalarExpr = FunctionCall::new(None, "plus", vec![], vec![
            col(1, n_i64.clone()),
            i64_lit(5),
        ])?
        .into();
        let outer = eval(vec![(1, plus_5), (2, col(1, n_i64.clone()))], inner);
        let (items, tables) = extract_constant_dummy_row(&outer, &ctx, false)?.unwrap();
        assert_eq!(tables, vec![4]);
        assert_eq!(items.len(), 2);
        assert_eq!(
            items[0].scalar,
            ScalarExpr::TypedConstantExpr(
                ConstantExpr {
                    span: None,
                    value: Scalar::Number(NumberScalar::Int64(15))
                },
                n_i64.clone()
            )
        );
        assert_eq!(
            items[1].scalar,
            ScalarExpr::TypedConstantExpr(
                ConstantExpr {
                    span: None,
                    value: Scalar::Number(NumberScalar::Int64(10))
                },
                n_i64
            )
        );

        // Same-layer sibling reference, unresolved column, and volatile scalar must all be rejected.
        let dummy = SExpr::create_leaf(DummyTableScan::new());
        let rand: ScalarExpr = FunctionCall::new(None, "rand", vec![], vec![])?.into();
        for bad in [
            eval(vec![(1, i64_lit(10)), (2, col(1, i64_ty()))], dummy.clone()),
            eval(vec![(1, col(99, i64_ty()))], dummy.clone()),
            eval(vec![(1, rand)], dummy),
        ] {
            assert!(extract_constant_dummy_row(&bad, &ctx, false)?.is_none());
        }
        Ok(())
    }

    #[test]
    fn test_constant_join_elimination_matrix_and_guards() -> Result<()> {
        let non_const = eval(
            vec![(0, col(0, i64_ty()))],
            SExpr::create_leaf(DummyTableScan::new()),
        );
        let const_side = |tables: Vec<usize>| {
            eval(
                vec![(1, i64_lit(42))],
                SExpr::create_leaf(DummyTableScan::with_source_tables(tables)),
            )
        };
        let gte: ScalarExpr = FunctionCall::new(None, "gte", vec![], vec![
            col(0, i64_ty()),
            col(1, i64_ty()),
        ])?
        .into();

        // Inner join eliminates constant right, moves equi + non-equi to Filter, records folded tables.
        let md = Metadata::default_ref();
        let inner = Join {
            join_type: JoinType::Inner,
            equi_conditions: vec![JoinEquiCondition::new(
                col(0, i64_ty()),
                col(1, i64_ty()),
                false,
            )],
            non_equi_conditions: vec![gte.clone()],
            ..Default::default()
        };
        let out = apply(inner, non_const.clone(), const_side(vec![2, 5]), &md)?.unwrap();
        assert!(matches!(out.plan(), RelOperator::Filter(f) if f.predicates.len() == 2));
        assert!(matches!(out.child(0)?.plan(), RelOperator::EvalScalar(_)));
        assert_eq!(
            *md.read().folded_source_table_indexes(),
            BTreeSet::from([2, 5])
        );

        // A NULL-safe key keeps matching NULLs in the Filter.
        let n_i64 = i64_ty().wrap_nullable();
        let null_safe_key = JoinEquiCondition::new(col(0, n_i64.clone()), col(1, n_i64), true);
        let null_safe = Join {
            join_type: JoinType::Inner,
            equi_conditions: vec![null_safe_key.clone()],
            ..Default::default()
        };
        let md = Metadata::default_ref();
        let out = apply(null_safe, non_const.clone(), const_side(vec![]), &md)?.unwrap();
        let RelOperator::Filter(filter) = out.plan() else {
            panic!("expected a Filter, got {:?}", out.plan());
        };
        assert_eq!(filter.predicates, vec![
            null_safe_key.to_predicate()?.unwrap()
        ]);
        assert!(
            NullSafeEquality::match_scalar(&filter.predicates[0])
                .unwrap()
                .matches_nulls
        );

        // Cross join eliminates constant left.
        let md = Metadata::default_ref();
        let out = apply(
            Join {
                join_type: JoinType::Cross,
                ..Default::default()
            },
            const_side(vec![3]),
            non_const.clone(),
            &md,
        )?
        .unwrap();
        assert!(matches!(out.plan(), RelOperator::EvalScalar(_)));
        assert_eq!(out.child(0)?, &non_const);
        assert_eq!(
            *md.read().folded_source_table_indexes(),
            BTreeSet::from([3])
        );

        // LeftSingle (with single_to_inner) applies Filter + wraps nullable; unconditional LeftSingle wraps nullable.
        let md = Metadata::default_ref();
        let ls_inner = Join {
            join_type: JoinType::LeftSingle,
            single_to_inner: Some(JoinType::LeftSingle),
            non_equi_conditions: vec![gte.clone()],
            ..Default::default()
        };
        let out = apply(ls_inner, non_const.clone(), const_side(vec![]), &md)?.unwrap();
        assert!(matches!(out.plan(), RelOperator::Filter(_)));
        assert!(
            matches!(out.child(0)?.plan(), RelOperator::EvalScalar(e) if e.items[0].scalar.data_type().is_nullable())
        );

        let out = apply(
            Join {
                join_type: JoinType::LeftSingle,
                ..Default::default()
            },
            non_const.clone(),
            const_side(vec![]),
            &md,
        )?
        .unwrap();
        assert!(
            matches!(out.plan(), RelOperator::EvalScalar(e) if e.items[0].scalar.data_type().is_nullable())
        );

        // Untouched cases: null-safe key without a predicate form, conditional outer without single_to_inner, lateral, runtime_filters, semi.
        for skip in [
            Join {
                join_type: JoinType::Inner,
                equi_conditions: vec![JoinEquiCondition::new(
                    col(0, DataType::Variant),
                    col(1, DataType::Variant),
                    true,
                )],
                ..Default::default()
            },
            Join {
                join_type: JoinType::Left,
                non_equi_conditions: vec![gte],
                ..Default::default()
            },
            Join {
                join_type: JoinType::Cross,
                is_lateral: true,
                ..Default::default()
            },
            Join {
                join_type: JoinType::LeftSemi,
                ..Default::default()
            },
            Join {
                join_type: JoinType::Inner,
                runtime_filters: vec![JoinRuntimeFilter {
                    id: 0,
                    op: RuntimeFilterOp::Eq,
                    probe_key: i64_lit(1),
                    build_key: i64_lit(1),
                }],
                ..Default::default()
            },
        ] {
            let md = Metadata::default_ref();
            assert!(apply(skip, non_const.clone(), const_side(vec![1]), &md)?.is_none());
            assert!(md.read().folded_source_table_indexes().is_empty());
        }
        Ok(())
    }
}
