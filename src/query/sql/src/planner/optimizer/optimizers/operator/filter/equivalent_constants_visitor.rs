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

use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::cast_scalar;
use databend_common_expression::conversion::common_super_type_with_conversion;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::ScalarExpr;
use crate::optimizer::optimizers::operator::filter::remove_trivial_type_cast;
use crate::plans::BoundColumnRef;
use crate::plans::ComparisonOp;
use crate::plans::FunctionCall;
use crate::plans::LambdaFunc;
use crate::plans::VisitorMut;
use crate::plans::walk_expr_mut;

// EquivalentConstantsVisitor is used to collect the equivalent relationship between Column and Scalar from the bottom to the bottom,
// replacing the Column in the upper expression with Scalar to make the Predicate easier to push down
// e.g. [b = 3 and a between b and b + 2] => [b = 3 and a between 3 and 5]
pub struct EquivalentConstantsVisitor {
    left_visitor: EquivalentConstantsVisitorInner,
    right_visitor: EquivalentConstantsVisitorInner,
}

impl Default for EquivalentConstantsVisitor {
    fn default() -> Self {
        Self {
            left_visitor: EquivalentConstantsVisitorInner::default().left_visit_order(true),
            right_visitor: EquivalentConstantsVisitorInner::default().left_visit_order(false),
        }
    }
}

impl VisitorMut<'_> for EquivalentConstantsVisitor {
    fn visit(&mut self, expr: &'_ mut ScalarExpr) -> Result<()> {
        self.left_visitor.visit(expr)?;
        self.right_visitor.visit(expr)
    }
}

pub struct EquivalentConstantsVisitorInner {
    eq_constants: HashMap<BoundColumnRef, ScalarExpr>,
    left_visit_order: bool,
    /// Whether the expression being visited must be true for the row to be kept.
    ///
    /// Only then does `col = const` assert anything about the row, so only then may it be
    /// recorded as an equivalence. A conjunction nested under another function, e.g.
    /// `is_null(a = 1 AND a = 2)`, `if(a = 1 AND a = 2, ...)`, is merely evaluated: folding
    /// it to `false` would erase the difference between FALSE and NULL that the enclosing
    /// function observes. Inherited equivalences may still be *substituted* anywhere,
    /// because they hold for every row that reaches the expression.
    asserted: bool,
}

impl Default for EquivalentConstantsVisitorInner {
    fn default() -> Self {
        Self {
            eq_constants: HashMap::new(),
            left_visit_order: false,
            asserted: true,
        }
    }
}

impl EquivalentConstantsVisitorInner {
    fn eq_constants(mut self, eq_constants: HashMap<BoundColumnRef, ScalarExpr>) -> Self {
        self.eq_constants = eq_constants;
        self
    }

    fn asserted(mut self, asserted: bool) -> Self {
        self.asserted = asserted;
        self
    }

    fn left_visit_order(mut self, left_visit_order: bool) -> Self {
        self.left_visit_order = left_visit_order;
        self
    }

    fn normalize_equivalent_constant(
        column: &BoundColumnRef,
        expr: ScalarExpr,
    ) -> Result<ScalarExpr> {
        let (constant, value) = match &expr {
            ScalarExpr::ConstantExpr(constant) | ScalarExpr::TypedConstantExpr(constant, _)
                if matches!(
                    constant.value,
                    Scalar::Null | Scalar::EmptyArray | Scalar::EmptyMap
                ) =>
            {
                (constant.clone(), constant.value.clone())
            }
            _ => return Ok(expr),
        };

        let target_type = match (&value, column.column.data_type.remove_nullable()) {
            (Scalar::EmptyArray, target_type @ DataType::Array(_))
            | (Scalar::EmptyMap, target_type @ DataType::Map(_)) => target_type,
            (Scalar::Null, _) if column.column.data_type.is_nullable_or_null() => {
                column.column.data_type.as_ref().clone()
            }
            _ => return Ok(expr),
        };
        let value = cast_scalar(constant.span, value, &target_type, &BUILTIN_FUNCTIONS)?;
        Ok(ScalarExpr::TypedConstantExpr(
            crate::plans::ConstantExpr {
                span: constant.span,
                value,
            },
            target_type,
        ))
    }
}

impl VisitorMut<'_> for EquivalentConstantsVisitorInner {
    fn visit(&mut self, expr: &mut ScalarExpr) -> Result<()> {
        walk_expr_mut(self, expr)?;

        if let ScalarExpr::BoundColumnRef(column) = expr {
            if let Some(eq_expr) = self.eq_constants.get(column) {
                *expr = eq_expr.clone();
            }
        }
        Ok(())
    }

    fn visit_function_call(&mut self, func: &'_ mut FunctionCall) -> Result<()> {
        match func.func_name.as_str() {
            "same_stored_value" => {
                // `same_stored_value` compares physical stored representations rather than SQL `=`,
                // so logical equality constants (`col = const`) must not be substituted inside it.
                return func.refresh_return_type();
            }
            "or" | "or_filters" => {
                for expr in &mut func.arguments {
                    let mut visitor = EquivalentConstantsVisitorInner::default()
                        .left_visit_order(self.left_visit_order)
                        .asserted(self.asserted);
                    visitor.visit(expr)?;
                }
            }
            "and" | "and_filters" => {
                if self.left_visit_order {
                    for expr in func.arguments.iter_mut() {
                        self.visit(expr)?;
                    }
                } else {
                    for expr in func.arguments.iter_mut().rev() {
                        self.visit(expr)?;
                    }
                }
            }
            _ => {
                for expr in &mut func.arguments {
                    let mut visitor = EquivalentConstantsVisitorInner::default()
                        .eq_constants(self.eq_constants.clone())
                        .left_visit_order(self.left_visit_order)
                        .asserted(false);
                    visitor.visit(expr)?;
                }
                let Some(op) = ComparisonOp::try_from_func_name(&func.func_name) else {
                    return func.refresh_return_type();
                };

                let (left, right) =
                    remove_trivial_type_cast(func.arguments[0].clone(), func.arguments[1].clone());
                if left != func.arguments[0] {
                    func.arguments[0] = left;
                }
                if right != func.arguments[1] {
                    func.arguments[1] = right;
                }
                if !matches!(op, ComparisonOp::Equal) || !self.asserted {
                    return func.refresh_return_type();
                }

                match (func.arguments[0].clone(), func.arguments[1].clone()) {
                    (
                        ScalarExpr::BoundColumnRef(left_column),
                        ScalarExpr::BoundColumnRef(right_column),
                    ) => {
                        if !common_super_type_with_conversion(
                            left_column.column.data_type.as_ref(),
                            right_column.column.data_type.as_ref(),
                        )
                        .is_some_and(|conversion| conversion.is_safe_for_equality_inference())
                        {
                            return Ok(());
                        }

                        match (
                            self.eq_constants.get(&left_column).cloned(),
                            self.eq_constants.get(&right_column).cloned(),
                        ) {
                            (Some(left_eq_expr), Some(right_eq_expr)) => {
                                if left_eq_expr != right_eq_expr {
                                    self.eq_constants.remove(&left_column);
                                    self.eq_constants.remove(&right_column);
                                }
                            }
                            (Some(left_eq_expr), None) => {
                                self.eq_constants.insert(right_column, left_eq_expr);
                            }
                            (None, Some(right_eq_expr)) => {
                                self.eq_constants.insert(left_column, right_eq_expr);
                            }
                            (None, None) => (),
                        }
                    }
                    (ScalarExpr::BoundColumnRef(column), expr)
                    | (expr, ScalarExpr::BoundColumnRef(column))
                        if expr.used_columns().is_empty()
                            && common_super_type_with_conversion(
                                column.column.data_type.as_ref(),
                                expr.data_type().as_ref(),
                            )
                            .is_some_and(|conversion| {
                                conversion.is_safe_for_equality_inference()
                            }) =>
                    {
                        let expr = Self::normalize_equivalent_constant(&column, expr)?;
                        self.eq_constants.insert(column, expr);
                    }
                    _ => (),
                }
            }
        }
        func.refresh_return_type()
    }

    fn visit_lambda_function(&mut self, lambda: &mut LambdaFunc) -> Result<()> {
        for argument in &mut lambda.args {
            let mut visitor = EquivalentConstantsVisitorInner::default()
                .eq_constants(self.eq_constants.clone())
                .left_visit_order(self.left_visit_order)
                .asserted(false);
            visitor.visit(argument)?;
        }
        lambda.refresh_return_type()
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::Scalar;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;

    use super::EquivalentConstantsVisitorInner;
    use crate::ColumnBindingBuilder;
    use crate::Symbol;
    use crate::Visibility;
    use crate::plans::BoundColumnRef;
    use crate::plans::ConstantExpr;
    use crate::plans::ScalarExpr;

    #[test]
    fn test_normalize_empty_array_preserves_column_element_type() {
        let array_type = DataType::Array(Box::new(DataType::Number(NumberDataType::Int64)));
        let column = BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                "a".to_string(),
                Symbol::new(0),
                Box::new(array_type.clone().wrap_nullable()),
                Visibility::Visible,
            )
            .build(),
        };
        let empty_array = ScalarExpr::ConstantExpr(ConstantExpr {
            span: None,
            value: Scalar::EmptyArray,
        });

        let normalized =
            EquivalentConstantsVisitorInner::normalize_equivalent_constant(&column, empty_array)
                .unwrap();
        let ScalarExpr::TypedConstantExpr(constant, data_type) = normalized else {
            panic!("expected a typed array constant");
        };

        assert_eq!(data_type, array_type);
        assert!(constant.value.as_ref().is_value_of_type(&data_type));
        let Scalar::Array(elements) = constant.value else {
            panic!("expected a physical array scalar");
        };
        assert_eq!(elements.len(), 0);
        assert_eq!(
            elements.data_type(),
            DataType::Number(NumberDataType::Int64)
        );
    }

    #[test]
    fn test_same_stored_value_resists_logical_equality_substitution() {
        use super::EquivalentConstantsVisitor;
        use crate::plans::FunctionCall;
        use crate::plans::VisitorMut;

        let col = BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                "p".to_string(),
                Symbol::new(0),
                Box::new(DataType::Interval),
                Visibility::Visible,
            )
            .build(),
        };
        let interval_const = ScalarExpr::TypedConstantExpr(
            ConstantExpr {
                span: None,
                value: Scalar::default_value(&DataType::Interval),
            },
            DataType::Interval,
        );

        let eq_pred = ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: "eq".to_string(),
            params: vec![],
            arguments: vec![
                ScalarExpr::BoundColumnRef(col.clone()),
                interval_const.clone(),
            ],
            return_type: Box::new(DataType::Boolean),
            resolved: Default::default(),
        });
        let not_same_pred = ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: "not".to_string(),
            params: vec![],
            arguments: vec![ScalarExpr::FunctionCall(FunctionCall {
                span: None,
                func_name: "same_stored_value".to_string(),
                params: vec![],
                arguments: vec![ScalarExpr::BoundColumnRef(col.clone()), interval_const],
                return_type: Box::new(DataType::Boolean),
                resolved: Default::default(),
            })],
            return_type: Box::new(DataType::Boolean),
            resolved: Default::default(),
        });
        let mut conj = ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: "and".to_string(),
            params: vec![],
            arguments: vec![eq_pred, not_same_pred],
            return_type: Box::new(DataType::Boolean),
            resolved: Default::default(),
        });

        EquivalentConstantsVisitor::default()
            .visit(&mut conj)
            .unwrap();

        let ScalarExpr::FunctionCall(and_call) = &conj else {
            panic!("expected conjunction");
        };
        let ScalarExpr::FunctionCall(not_call) = &and_call.arguments[1] else {
            panic!("expected not(...)");
        };
        let ScalarExpr::FunctionCall(same_call) = &not_call.arguments[0] else {
            panic!("expected same_stored_value(...)");
        };
        assert_eq!(same_call.arguments[0], ScalarExpr::BoundColumnRef(col));
    }
}
