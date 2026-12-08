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

use std::sync::Arc;

use databend_common_exception::Result;

use crate::ColumnSet;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::EvalScalar;
use crate::plans::Filter;
use crate::plans::RelOp;
use crate::plans::ScalarExpr;
use crate::plans::WindowGroup;

/// Pulls non-dependent pure `EvalScalar` projections above a top-N window
/// filter so expensive projections (e.g. JSONB extractions in a subquery under
/// `QUALIFY ROW_NUMBER() ... = 1`) are evaluated only on surviving top-N rows
/// and are not shuffled through `WindowPartition`.
///
/// Input:
///   Filter (rn = 1)
///     \
///      WindowGroup (top = Some(n))
///        \
///         EvalScalar (stay_items + pull_up_items)
///           \
///            child
///
/// Output:
///   EvalScalar (pull_up_items)
///     \
///      Filter (rn = 1)
///        \
///         WindowGroup (top = Some(n))
///           \
///            [EvalScalar (stay_items)]
///              \
///               child
pub struct RulePushDownWindowTopNEvalScalar {
    id: RuleID,
    matchers: Vec<Matcher>,
}

impl RulePushDownWindowTopNEvalScalar {
    pub fn new() -> Self {
        Self {
            id: RuleID::PushDownWindowTopNEvalScalar,
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Filter,
                children: vec![Matcher::MatchOp {
                    op_type: RelOp::WindowGroup,
                    children: vec![Matcher::MatchOp {
                        op_type: RelOp::EvalScalar,
                        children: vec![Matcher::Leaf],
                    }],
                }],
            }],
        }
    }
}

impl Default for RulePushDownWindowTopNEvalScalar {
    fn default() -> Self {
        Self::new()
    }
}

impl Rule for RulePushDownWindowTopNEvalScalar {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let filter: Filter = s_expr.plan().clone().try_into()?;
        let window_expr = s_expr.child(0)?;
        let window_group: WindowGroup = window_expr.plan().clone().try_into()?;

        if !window_group.windows.iter().any(|w| w.top.is_some()) {
            return Ok(());
        }

        let eval_expr = window_expr.child(0)?;
        let eval_scalar: EvalScalar = eval_expr.plan().clone().try_into()?;
        if eval_scalar.items.is_empty() {
            return Ok(());
        }

        let child_expr = eval_expr.child(0)?;
        let child_output_cols = RelExpr::with_s_expr(child_expr)
            .derive_relational_prop()?
            .output_columns
            .clone();

        let mut needed_columns = window_group.used_columns()?;
        for pred in &filter.predicates {
            pred.collect_used_columns(&mut needed_columns);
        }

        let mut window_output_cols = ColumnSet::new();
        for item in &window_group.scalar_items {
            window_output_cols.insert(item.index);
        }
        for window in &window_group.windows {
            window_output_cols.insert(window.index);
        }

        let eval_output_cols: ColumnSet = eval_scalar.items.iter().map(|i| i.index).collect();

        let mut stay_items = Vec::new();
        let mut pull_up_items = Vec::new();

        for item in eval_scalar.items {
            let is_identity = matches!(
                &item.scalar,
                ScalarExpr::BoundColumnRef(col) if col.column.index == item.index
            );
            let used = item.scalar.used_columns();
            // Only pull up items whose input columns are already kept alive by
            // `WindowGroup` or `Filter`. Otherwise pulling a narrowing
            // extraction (such as `data['item']`) above `WindowGroup` would
            // force the unprojected wide base column (`data`) to be carried
            // through `WindowPartition` instead of being pruned beforehand.
            let can_pull_up = !is_identity
                && !needed_columns.contains(&item.index)
                && !child_output_cols.contains(&item.index)
                && !window_output_cols.contains(&item.index)
                && item.scalar.is_deterministic()
                && !item.scalar.has_subquery()
                && !item.scalar.depends_on_other_rows()
                && used.is_subset(&child_output_cols)
                && used.is_subset(&needed_columns)
                && used.is_disjoint(&eval_output_cols);

            if can_pull_up {
                pull_up_items.push(item);
            } else {
                stay_items.push(item);
            }
        }

        if pull_up_items.is_empty() {
            return Ok(());
        }

        let window_child = if stay_items.is_empty() {
            child_expr.clone()
        } else {
            SExpr::create_unary(
                Arc::new(EvalScalar { items: stay_items }.into()),
                Arc::new(child_expr.clone()),
            )
        };

        let new_window = SExpr::create_unary(window_expr.plan.clone(), Arc::new(window_child));
        let new_filter = SExpr::create_unary(s_expr.plan.clone(), Arc::new(new_window));
        let mut result = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: pull_up_items,
                }
                .into(),
            ),
            Arc::new(new_filter),
        );
        result.set_applied_rule(&self.id);
        state.add_result(result);

        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchemaRefExt;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::Symbol;
    use crate::binder::Visibility;
    use crate::binder::WindowOrderByInfo;
    use crate::plans::BoundColumnRef;
    use crate::plans::ConstantExpr;
    use crate::plans::ConstantTableScan;
    use crate::plans::FunctionCall;
    use crate::plans::Operator;
    use crate::plans::ScalarItem;
    use crate::plans::Window;
    use crate::plans::WindowFuncFrame;
    use crate::plans::WindowFuncType;

    fn col_ref(index: usize, name: &str, ty: DataType) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                name.to_string(),
                Symbol::new(index),
                Box::new(ty),
                Visibility::Visible,
            )
            .build(),
        })
    }

    fn func_call(name: &str, args: Vec<ScalarExpr>, return_type: DataType) -> ScalarExpr {
        ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: name.to_string(),
            params: vec![],
            arguments: args,
            return_type: Box::new(return_type),
        })
    }

    fn base_scan() -> SExpr {
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("0", DataType::String),
            DataField::new("1", DataType::Number(NumberDataType::Int64)),
            DataField::new("2", DataType::Variant),
        ]);
        let output_columns = ColumnSet::from([Symbol::new(0), Symbol::new(1), Symbol::new(2)]);
        SExpr::create_leaf(Arc::new(
            ConstantTableScan::new_empty_scan(schema, output_columns).into(),
        ))
    }

    fn make_window_group(top: Option<usize>) -> WindowGroup {
        WindowGroup {
            windows: vec![Window {
                span: None,
                index: Symbol::new(20),
                function: WindowFuncType::RowNumber,
                arguments: vec![],
                partition_by: vec![ScalarItem {
                    scalar: col_ref(0, "id", DataType::String),
                    index: Symbol::new(0),
                }],
                order_by: vec![WindowOrderByInfo {
                    order_by_item: ScalarItem {
                        scalar: col_ref(10, "tx_key", DataType::Number(NumberDataType::Int64)),
                        index: Symbol::new(10),
                    },
                    asc: Some(false),
                    nulls_first: Some(false),
                }],
                frame: WindowFuncFrame::default(),
                limit: None,
                top,
            }],
            scalar_items: vec![],
        }
    }

    fn make_filter_rn_eq_1() -> Filter {
        let eq_fn = func_call(
            "eq",
            vec![
                col_ref(20, "rn", DataType::Number(NumberDataType::UInt64)),
                ScalarExpr::ConstantExpr(ConstantExpr {
                    span: None,
                    value: Scalar::Number(NumberScalar::UInt64(1)),
                }),
            ],
            DataType::Boolean,
        );
        Filter {
            predicates: vec![eq_fn],
        }
    }

    #[test]
    fn test_pull_up_non_dependent_eval_scalar_above_top1_window() -> Result<()> {
        let stay_item = ScalarItem {
            scalar: col_ref(1, "tx", DataType::Number(NumberDataType::Int64)),
            index: Symbol::new(10),
        };
        let pull_up_item = ScalarItem {
            scalar: func_call(
                "length",
                vec![col_ref(0, "id", DataType::String)],
                DataType::Number(NumberDataType::UInt64),
            ),
            index: Symbol::new(11),
        };

        let eval = EvalScalar {
            items: vec![stay_item.clone(), pull_up_item.clone()],
        };
        let expr = SExpr::create_unary(
            Arc::new(make_filter_rn_eq_1().into()),
            Arc::new(SExpr::create_unary(
                Arc::new(make_window_group(Some(1)).into()),
                Arc::new(SExpr::create_unary(
                    Arc::new(eval.into()),
                    Arc::new(base_scan()),
                )),
            )),
        );

        let rule = RulePushDownWindowTopNEvalScalar::new();
        let mut result = TransformResult::new();
        rule.apply(&expr, &mut result)?;
        assert_eq!(result.results().len(), 1);

        let rewritten = &result.results()[0];
        let top_eval: EvalScalar = rewritten.plan().clone().try_into()?;
        assert_eq!(top_eval.items, vec![pull_up_item]);

        let filter_node = rewritten.child(0)?;
        assert_eq!(filter_node.plan().rel_op(), RelOp::Filter);
        let win_node = filter_node.child(0)?;
        assert_eq!(win_node.plan().rel_op(), RelOp::WindowGroup);
        let low_eval: EvalScalar = win_node.child(0)?.plan().clone().try_into()?;
        assert_eq!(low_eval.items, vec![stay_item]);
        Ok(())
    }

    #[test]
    fn test_no_pull_up_when_window_has_no_top_n() -> Result<()> {
        let pull_up_item = ScalarItem {
            scalar: func_call(
                "length",
                vec![col_ref(0, "id", DataType::String)],
                DataType::Number(NumberDataType::UInt64),
            ),
            index: Symbol::new(11),
        };
        let expr = SExpr::create_unary(
            Arc::new(make_filter_rn_eq_1().into()),
            Arc::new(SExpr::create_unary(
                Arc::new(make_window_group(None).into()),
                Arc::new(SExpr::create_unary(
                    Arc::new(
                        EvalScalar {
                            items: vec![pull_up_item],
                        }
                        .into(),
                    ),
                    Arc::new(base_scan()),
                )),
            )),
        );

        let rule = RulePushDownWindowTopNEvalScalar::new();
        let mut result = TransformResult::new();
        rule.apply(&expr, &mut result)?;
        assert!(result.results().is_empty());
        Ok(())
    }

    #[test]
    fn test_no_pull_up_for_filter_dependent_item() -> Result<()> {
        let filter_dep_item = ScalarItem {
            scalar: func_call(
                "length",
                vec![col_ref(0, "id", DataType::String)],
                DataType::Number(NumberDataType::UInt64),
            ),
            index: Symbol::new(11),
        };
        let mut filter = make_filter_rn_eq_1();
        let extra_pred = func_call(
            "gt",
            vec![
                col_ref(11, "len_id", DataType::Number(NumberDataType::UInt64)),
                ScalarExpr::ConstantExpr(ConstantExpr {
                    span: None,
                    value: Scalar::Number(NumberScalar::UInt64(0)),
                }),
            ],
            DataType::Boolean,
        );
        filter.predicates.push(extra_pred);

        let expr = SExpr::create_unary(
            Arc::new(filter.into()),
            Arc::new(SExpr::create_unary(
                Arc::new(make_window_group(Some(1)).into()),
                Arc::new(SExpr::create_unary(
                    Arc::new(
                        EvalScalar {
                            items: vec![filter_dep_item],
                        }
                        .into(),
                    ),
                    Arc::new(base_scan()),
                )),
            )),
        );

        let rule = RulePushDownWindowTopNEvalScalar::new();
        let mut result = TransformResult::new();
        rule.apply(&expr, &mut result)?;
        assert!(result.results().is_empty());
        Ok(())
    }

    #[test]
    fn test_no_pull_up_when_widening_window_with_unneeded_base_col() -> Result<()> {
        // `data` (col 2, VARIANT) is NOT needed by WindowGroup or Filter; pulling
        // `get_path(data, ...)` above WindowGroup would force wide `data` through
        // WindowPartition instead of pruning it beforehand.
        let extract_item = ScalarItem {
            scalar: func_call(
                "get",
                vec![
                    col_ref(2, "data", DataType::Variant),
                    ScalarExpr::ConstantExpr(ConstantExpr {
                        span: None,
                        value: Scalar::String("item".to_string()),
                    }),
                ],
                DataType::Variant,
            ),
            index: Symbol::new(12),
        };

        let expr = SExpr::create_unary(
            Arc::new(make_filter_rn_eq_1().into()),
            Arc::new(SExpr::create_unary(
                Arc::new(make_window_group(Some(1)).into()),
                Arc::new(SExpr::create_unary(
                    Arc::new(
                        EvalScalar {
                            items: vec![extract_item],
                        }
                        .into(),
                    ),
                    Arc::new(base_scan()),
                )),
            )),
        );

        let rule = RulePushDownWindowTopNEvalScalar::new();
        let mut result = TransformResult::new();
        rule.apply(&expr, &mut result)?;
        assert!(result.results().is_empty());
        Ok(())
    }
}
