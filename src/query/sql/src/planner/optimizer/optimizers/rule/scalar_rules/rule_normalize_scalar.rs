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

use databend_common_ast::Span;
use databend_common_exception::Result;
use databend_common_expression::Scalar;

use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::optimizer::optimizers::rule::constant::is_falsy;
use crate::optimizer::optimizers::rule::constant::is_true;
use crate::plans::ConstantExpr;
use crate::plans::Filter;
use crate::plans::FunctionCall;
use crate::plans::RelOp;
use crate::plans::ScalarExpr;
use crate::plans::VisitorMut;

pub struct RuleNormalizeScalarFilter {
    matchers: Vec<Matcher>,
}

impl RuleNormalizeScalarFilter {
    pub fn new() -> Self {
        Self {
            matchers: vec![
                // Filter
                //  \
                //   *
                Matcher::MatchOp {
                    op_type: RelOp::Filter,
                    children: vec![Matcher::Leaf],
                },
                // Scan
                Matcher::MatchOp {
                    op_type: RelOp::Scan,
                    children: vec![],
                },
            ],
        }
    }
}

impl Rule for RuleNormalizeScalarFilter {
    fn id(&self) -> RuleID {
        RuleID::NormalizeScalarFilter
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let i = self
            .matchers
            .iter()
            .position(|matcher| matcher.matches(s_expr))
            .unwrap();
        self.apply_matcher(i, s_expr, state)
    }

    fn apply_matcher(&self, i: usize, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        match i {
            0 => {
                let filter = s_expr.plan.as_filter().unwrap();
                let Some(predicates) = RewritePredicates {}.rewrite(&filter.predicates)? else {
                    return Ok(());
                };
                state.add_result(s_expr.replace_plan(Filter { predicates }));
                Ok(())
            }
            1 => {
                let scan = s_expr.plan.as_scan().unwrap();
                let Some(predicates) = &scan.push_down_predicates else {
                    return Ok(());
                };
                let Some(predicates) = RewritePredicates {}.rewrite(predicates)? else {
                    return Ok(());
                };
                let mut scan = scan.clone();
                scan.push_down_predicates = Some(predicates);
                state.add_result(s_expr.replace_plan(scan));
                Ok(())
            }
            _ => unreachable!(),
        }
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

impl Default for RuleNormalizeScalarFilter {
    fn default() -> Self {
        Self::new()
    }
}

struct RewritePredicates {}

impl RewritePredicates {
    fn rewrite(&mut self, predicates: &[ScalarExpr]) -> Result<Option<Vec<ScalarExpr>>> {
        if !Self::may_rewrite(predicates) {
            return Ok(None);
        }

        let mut expr = match predicates {
            // `and_filters` of no predicate is true.
            [] => ConstantExpr {
                span: None,
                value: Scalar::Boolean(true),
            }
            .into(),
            [predicate] => predicate.clone(),
            predicates => {
                FunctionCall::new(None, "and_filters", vec![], predicates.to_vec())?.into()
            }
        };
        self.visit(&mut expr)?;

        match expr {
            ScalarExpr::FunctionCall(FunctionCall {
                func_name,
                arguments,
                ..
            }) if func_name == "and_filters" => {
                if arguments == predicates {
                    Ok(None)
                } else {
                    Ok(Some(arguments))
                }
            }
            expr => Ok(Some(vec![expr])),
        }
    }

    fn may_rewrite(predicates: &[ScalarExpr]) -> bool {
        predicates.is_empty()
            || predicates.iter().any(|predicate| {
                if is_true(predicate) || is_falsy(predicate) {
                    return true;
                }

                let ScalarExpr::FunctionCall(call) = predicate else {
                    return false;
                };

                match call.func_name.as_str() {
                    "and" | "and_filters" | "or" | "or_filters" => true,
                    "not" => matches!(
                        call.arguments.first(),
                        Some(ScalarExpr::FunctionCall(inner)) if inner.func_name == "not"
                    ),
                    _ => false,
                }
            })
    }

    fn rewrite_and(
        &mut self,
        span: Span,
        arguments: &mut Vec<ScalarExpr>,
    ) -> Result<Option<ScalarExpr>> {
        let func_arguments = std::mem::take(arguments);
        for mut arg in func_arguments {
            self.visit(&mut arg)?;
            let inner_arguments = if let ScalarExpr::FunctionCall(call) = &mut arg
                && &call.func_name == "and_filters"
            {
                std::mem::take(&mut call.arguments)
            } else {
                vec![arg]
            };

            for arg in inner_arguments {
                if is_true(&arg) {
                    continue;
                }
                if is_falsy(&arg) {
                    return Ok(Some(
                        ConstantExpr {
                            span,
                            value: Scalar::Boolean(false),
                        }
                        .into(),
                    ));
                }
                arguments.push(arg)
            }
        }

        if arguments.is_empty() {
            return Ok(Some(
                ConstantExpr {
                    span,
                    value: Scalar::Boolean(true),
                }
                .into(),
            ));
        }
        if arguments.len() == 1 {
            return Ok(arguments.pop());
        }
        Ok(None)
    }

    fn rewrite_or(
        &mut self,
        span: Span,
        arguments: &mut Vec<ScalarExpr>,
    ) -> Result<Option<ScalarExpr>> {
        let func_arguments = std::mem::take(arguments);
        for mut arg in func_arguments {
            self.visit(&mut arg)?;
            let inner_arguments = if let ScalarExpr::FunctionCall(call) = &mut arg
                && &call.func_name == "or_filters"
            {
                std::mem::take(&mut call.arguments)
            } else {
                vec![arg]
            };

            for arg in inner_arguments {
                if is_falsy(&arg) {
                    continue;
                }
                if is_true(&arg) {
                    return Ok(Some(arg));
                }
                arguments.push(arg);
            }
        }
        if arguments.is_empty() {
            return Ok(Some(
                ConstantExpr {
                    span,
                    value: Scalar::Boolean(false),
                }
                .into(),
            ));
        }
        if arguments.len() == 1 {
            return Ok(arguments.pop());
        }
        Ok(None)
    }
}

impl<'a> VisitorMut<'a> for RewritePredicates {
    fn visit(&mut self, expr: &'a mut ScalarExpr) -> Result<()> {
        let new_expr = match expr {
            ScalarExpr::FunctionCall(FunctionCall {
                span,
                func_name,
                arguments,
                ..
            }) => match func_name.as_str() {
                // A chain that remains is one `and_filters` or `or_filters` call of the
                // flattened arguments.
                "and" | "and_filters" => match self.rewrite_and(*span, arguments)? {
                    Some(expr) => Some(expr),
                    None => Some(
                        FunctionCall::new(*span, "and_filters", vec![], std::mem::take(arguments))?
                            .into(),
                    ),
                },
                "or" | "or_filters" => match self.rewrite_or(*span, arguments)? {
                    Some(expr) => Some(expr),
                    None => Some(
                        FunctionCall::new(*span, "or_filters", vec![], std::mem::take(arguments))?
                            .into(),
                    ),
                },
                "not" => {
                    if let ScalarExpr::FunctionCall(inner) = &mut arguments[0]
                        && inner.func_name == "not"
                    {
                        Some(inner.arguments.pop().unwrap())
                    } else {
                        None
                    }
                }
                _ => None,
            },
            _ => None,
        };
        if let Some(new_expr) = new_expr {
            *expr = new_expr;
        }
        Ok(())
    }
}
