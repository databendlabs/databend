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

use std::borrow::Cow;
use std::sync::Arc;

use itertools::Itertools;

use crate::Expr;
use crate::Function;
use crate::FunctionID;
use crate::FunctionRegistry;
use crate::LikePattern;
use crate::Scalar;
use crate::expr::*;
use crate::filter::SelectOp;
use crate::filter::select_expr_permutation::FilterPermutation;
use crate::generate_like_pattern;
use crate::type_check::convert_escape_pattern;
use crate::types::DataType;

/// The `SelectExpr` is used to represent the predicates expression.
#[derive(Clone, Debug)]
pub enum SelectExpr {
    // And SelectExprs.
    And((Vec<SelectExpr>, FilterPermutation)),
    // Or SelectExprs.
    Or((Vec<SelectExpr>, FilterPermutation)),
    // Compare operations: ((Equal | NotEqual | Gt | Lt | Gte | Lte), args, data type of args).
    Compare((SelectOp, Vec<Expr>, Vec<DataType>)),
    // Like operation: (column ref, like str, is not like).
    Like((Expr, Arc<LikePattern<'static>>, bool)),
    // Other operations: for example, like, is_null, is_not_null, etc.
    Others(Expr),
    // Boolean column: (column id, data type of column).
    BooleanColumn((usize, DataType)),
    // Boolean scalar: (scalar, data type of scalar).
    BooleanScalar((Scalar, DataType)),
}

pub struct SelectExprBuilder {
    not_function: (FunctionID, Arc<Function>),
    nullable_not_function: (FunctionID, Arc<Function>),
}

impl SelectExprBuilder {
    pub fn new(fn_registry: &'static FunctionRegistry) -> Self {
        let funcs =
            fn_registry.search_candidates("not", &[], &[Expr::<usize>::Constant(Constant {
                span: None,
                scalar: Scalar::Boolean(true),
                data_type: DataType::Boolean,
            })]);

        SelectExprBuilder {
            not_function: funcs
                .iter()
                .find(|candidate| candidate.1.signature.return_type.is_boolean())
                .unwrap()
                .clone()
                .into_owned(),
            nullable_not_function: funcs
                .iter()
                .find(|candidate| candidate.1.signature.return_type.is_nullable())
                .unwrap()
                .clone()
                .into_owned(),
        }
    }

    pub fn build(&mut self, expr: &Expr) -> SelectExprBuildResult {
        self.build_select_expr(expr, false)
    }

    // Build `SelectExpr` from `Expr`, return the `SelectExpr` and whether the `SelectExpr` contains `Or` operation.
    pub fn build_select_expr(&mut self, expr: &Expr, not: bool) -> SelectExprBuildResult {
        match expr {
            Expr::FunctionCall(FunctionCall {
                id: _,
                function,
                args,
                generics,
                ..
            }) => {
                let func_name = function.signature.name.as_str();
                if !not && matches!(func_name, "and" | "and_filters")
                    || not && matches!(func_name, "or" | "or_filters")
                {
                    let mut and_args = vec![];
                    let mut has_or = false;
                    let mut can_reorder = true;
                    let mut can_push_down_not = true;
                    for arg in args {
                        // Recursively flatten the AND expressions.
                        let result = self.build_select_expr(arg, not);
                        has_or |= result.has_or;
                        can_reorder &= result.can_reorder;
                        can_push_down_not &= result.can_push_down_not;
                        if let SelectExpr::And((select_expr, _)) = result.select_expr {
                            and_args.extend(select_expr);
                        } else {
                            and_args.push(result.select_expr);
                        }
                    }
                    let num_exprs = and_args.len();
                    let select_expr =
                        SelectExpr::And((and_args, FilterPermutation::new(num_exprs, can_reorder)));
                    SelectExprBuildResult::new(select_expr)
                        .has_or(has_or)
                        .can_reorder(can_reorder)
                        .can_push_down_not(can_push_down_not)
                } else if !not && matches!(func_name, "or" | "or_filters")
                    || not && matches!(func_name, "and" | "and_filters")
                {
                    let mut or_args = vec![];
                    let mut can_reorder = true;
                    let mut can_push_down_not = true;
                    for arg in args {
                        // Recursively flatten the OR expressions.
                        let result = self.build_select_expr(arg, not);
                        can_reorder &= result.can_reorder;
                        can_push_down_not &= result.can_push_down_not;
                        if let SelectExpr::Or((select_expr, _)) = result.select_expr {
                            or_args.extend(select_expr);
                        } else {
                            or_args.push(result.select_expr);
                        }
                    }
                    let num_exprs = or_args.len();
                    let select_expr =
                        SelectExpr::Or((or_args, FilterPermutation::new(num_exprs, can_reorder)));
                    SelectExprBuildResult::new(select_expr)
                        .has_or(true)
                        .can_reorder(can_reorder)
                        .can_push_down_not(can_push_down_not)
                } else {
                    match func_name {
                        "eq" | "noteq" | "gt" | "lt" | "gte" | "lte"
                            if function.signature.args_type.iter().all_equal() =>
                        {
                            let select_op =
                                SelectOp::try_from_func_name(&function.signature.name).unwrap();
                            let select_op = if not { select_op.not() } else { select_op };
                            let can_reorder =
                                Self::can_reorder(&args[0]) && Self::can_reorder(&args[1]);
                            SelectExprBuildResult::new(SelectExpr::Compare((
                                select_op,
                                args.clone(),
                                generics.clone(),
                            )))
                            .can_reorder(can_reorder)
                        }
                        "not" => {
                            let result = self.build_select_expr(&args[0], not ^ true);
                            if result.can_push_down_not {
                                result
                            } else {
                                self.other_select_expr(expr, not)
                            }
                        }
                        "like" => {
                            // LIKE is not commutative: only a constant RHS can be compiled
                            // as a pattern. A column-valued pattern needs the evaluator.
                            let (column, column_data_type, scalar) = match (&args[0], &args[1]) {
                                (
                                    Expr::ColumnRef(ColumnRef { data_type, .. }),
                                    Expr::Constant(Constant { scalar, .. }),
                                ) if matches!(
                                    data_type,
                                    DataType::String | DataType::Nullable(deref!(DataType::String))
                                ) =>
                                {
                                    (&args[0], data_type, scalar)
                                }
                                _ => {
                                    return SelectExprBuildResult::new(SelectExpr::Others(
                                        expr.clone(),
                                    ))
                                    .can_push_down_not(false);
                                }
                            };
                            let option_escape = args.get(2).and_then(|expr| match expr {
                                Expr::Constant(Constant {
                                    scalar: Scalar::String(escape),
                                    ..
                                }) => Some(escape),
                                _ => None,
                            });
                            let can_reorder = Self::can_reorder(column);
                            let is_string = matches!(
                                column_data_type,
                                DataType::String | DataType::Nullable(deref!(DataType::String))
                            );

                            match (scalar, is_string) {
                                (Scalar::String(like_str), true) => {
                                    let pattern = option_escape
                                        .and_then(|escape| {
                                            escape.chars().next().map(|escape| {
                                                convert_escape_pattern(like_str, escape)
                                            })
                                        })
                                        .unwrap_or(like_str.to_string())
                                        .into();
                                    let like_pattern: LikePattern<'static> =
                                        generate_like_pattern(Cow::Owned(pattern));

                                    SelectExprBuildResult::new(SelectExpr::Like((
                                        column.clone(),
                                        Arc::new(like_pattern),
                                        not,
                                    )))
                                    .can_reorder(can_reorder)
                                }
                                _ => SelectExprBuildResult::new(SelectExpr::Others(expr.clone()))
                                    .can_push_down_not(false)
                                    .can_reorder(can_reorder),
                            }
                        }
                        "is_true" => self.build_select_expr(&args[0], not),
                        _ => self
                            .other_select_expr(expr, not)
                            .can_reorder(Self::can_reorder(expr)),
                    }
                }
            }
            Expr::ColumnRef(ColumnRef { id, data_type, .. })
                if matches!(
                    data_type,
                    DataType::Boolean | DataType::Nullable(deref!(DataType::Boolean))
                ) =>
            {
                SelectExprBuildResult::new(SelectExpr::BooleanColumn((*id, data_type.clone())))
                    .can_push_down_not(false)
            }
            Expr::Constant(Constant {
                scalar,
                data_type:
                    data_type @ (DataType::Boolean | DataType::Nullable(deref!(DataType::Boolean))),
                ..
            }) => {
                let scalar = if not {
                    match scalar {
                        Scalar::Null => Scalar::Null,
                        Scalar::Boolean(x) => Scalar::Boolean(!x),
                        _ => unreachable!("The constant must be a boolean scalar"),
                    }
                } else {
                    scalar.clone()
                };
                SelectExprBuildResult::new(SelectExpr::BooleanScalar((scalar, data_type.clone())))
            }
            Expr::Cast(Cast { is_try, .. }) if *is_try => self.other_select_expr(expr, not),
            _ => self.other_select_expr(expr, not).can_reorder(false),
        }
    }

    // If a function may be use for filter short-circuiting, we can not perform filter reorder,
    // for example, for predicates `a != 0 and 3 / a > 1`，if we swap `a != 0` and `3 / a > 1`,
    // there will be a divide by zero error.
    pub fn can_reorder(expr: &Expr) -> bool {
        match expr {
            Expr::FunctionCall(FunctionCall { function, args, .. }) => {
                let func_name = function.signature.name.as_str();
                // There may be other functions that can be used for filter short-circuiting.
                let mut can_reorder = !matches!(func_name, "cast" | "div" | "divide" | "modulo")
                    && !func_name.starts_with("to_");
                if can_reorder {
                    for arg in args {
                        can_reorder &= Self::can_reorder(arg);
                    }
                }
                can_reorder
            }
            Expr::ColumnRef(_) | Expr::Constant(_) => true,
            Expr::Cast(Cast { is_try, .. }) if *is_try => true,
            _ => false,
        }
    }

    fn other_select_expr(&self, expr: &Expr, not: bool) -> SelectExprBuildResult {
        let can_push_down_not = !not
            || matches!(
                expr.data_type_remove_generics(),
                DataType::Boolean | DataType::Nullable(deref!(DataType::Boolean))
            );

        let expr = SelectExpr::Others(if not && can_push_down_not {
            self.wrap_not(expr.clone())
        } else {
            expr.clone()
        });

        SelectExprBuildResult::new(expr).can_push_down_not(can_push_down_not)
    }

    fn wrap_not(&self, expr: Expr) -> Expr {
        let data_type = expr.data_type_remove_generics();
        let (id, function) = if data_type.is_nullable() {
            self.nullable_not_function.clone()
        } else {
            self.not_function.clone()
        };
        FunctionCall {
            span: None,
            id: Box::new(id),
            return_type: function.signature.return_type.clone(),
            function,
            generics: vec![],
            args: vec![expr],
        }
        .into()
    }
}

pub struct SelectExprBuildResult {
    select_expr: SelectExpr,
    has_or: bool,
    can_reorder: bool,
    can_push_down_not: bool,
}

impl SelectExprBuildResult {
    fn new(select_expr: SelectExpr) -> Self {
        Self {
            select_expr,
            has_or: false,
            can_reorder: true,
            can_push_down_not: true,
        }
    }

    pub fn into(self) -> (SelectExpr, bool) {
        (self.select_expr, self.has_or)
    }

    pub fn has_or(mut self, has_or: bool) -> Self {
        self.has_or = has_or;
        self
    }

    pub fn can_reorder(mut self, can_order: bool) -> Self {
        self.can_reorder = can_order;
        self
    }

    pub fn can_push_down_not(mut self, can_push_down_not: bool) -> Self {
        self.can_push_down_not = can_push_down_not;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FunctionDomain;
    use crate::type_check::check_function;
    use crate::types::ArgType;
    use crate::types::BooleanType;
    use crate::types::Int64Type;
    use crate::types::NumberScalar;

    fn registry() -> &'static FunctionRegistry {
        let mut registry = FunctionRegistry::empty();
        registry.register_1_arg::<BooleanType, BooleanType, _>(
            "not",
            |_, _| FunctionDomain::Full,
            |a, _| !a,
        );
        for name in ["and_filters", "or_filters"] {
            registry.register_2_arg::<BooleanType, BooleanType, BooleanType, _>(
                name,
                |_, _, _| FunctionDomain::Full,
                |a, _, _| a,
            );
        }
        for name in ["noteq", "gt"] {
            registry.register_2_arg::<Int64Type, Int64Type, BooleanType, _>(
                name,
                |_, _, _| FunctionDomain::Full,
                |_, _, _| true,
            );
        }
        registry.register_2_arg::<Int64Type, Int64Type, Int64Type, _>(
            "div",
            |_, _, _| FunctionDomain::Full,
            |a, _, _| a,
        );
        Box::leak(Box::new(registry))
    }

    fn column(id: usize) -> Expr {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id,
            data_type: Int64Type::data_type(),
            display_name: format!("c{id}"),
        })
    }

    fn int64(value: i64) -> Expr {
        Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int64(value)),
            data_type: Int64Type::data_type(),
        })
    }

    // `inner(c0 <> 0, 3 / c0 > 1)` under `outer(.., c1 > 1)`, the left-deep shape of a filter of
    // three conjuncts, and the same with `c0 > 3` instead of the division.
    fn nested(registry: &'static FunctionRegistry, name: &str, fallible: bool) -> Expr {
        let call = |name: &str, args| check_function(None, name, &[], args, registry).unwrap();
        let guard = call("noteq", vec![column(0), int64(0)]);
        let guarded = if fallible {
            let quotient = call("div", vec![int64(3), column(0)]);
            call("gt", vec![quotient, int64(1)])
        } else {
            call("gt", vec![column(0), int64(3)])
        };
        let inner = call(name, vec![guard, guarded]);
        call(name, vec![inner, call("gt", vec![column(1), int64(1)])])
    }

    #[test]
    fn test_flattened_and_keeps_the_order_of_a_fallible_conjunct() {
        let registry = registry();
        for fallible in [true, false] {
            let result =
                SelectExprBuilder::new(registry).build(&nested(registry, "and_filters", fallible));
            assert_eq!(result.can_reorder, !fallible);
            let SelectExpr::And((exprs, _)) = result.select_expr else {
                panic!("expected a flattened AND");
            };
            assert_eq!(exprs.len(), 3);
        }
    }

    #[test]
    fn test_flattened_or_keeps_the_order_of_a_fallible_disjunct() {
        let registry = registry();
        for fallible in [true, false] {
            let result =
                SelectExprBuilder::new(registry).build(&nested(registry, "or_filters", fallible));
            assert_eq!(result.can_reorder, !fallible);
            let SelectExpr::Or((exprs, _)) = result.select_expr else {
                panic!("expected a flattened OR");
            };
            assert_eq!(exprs.len(), 3);
        }
    }
}
