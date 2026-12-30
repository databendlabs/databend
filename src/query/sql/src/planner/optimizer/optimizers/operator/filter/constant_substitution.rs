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
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::ExprVisitor;
use databend_common_expression::FoldRules;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionEval;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::visit_expr;
use databend_common_functions::BUILTIN_FUNCTIONS;

use super::normalize_comparison::normalize_comparison;
use crate::ColumnBinding;
use crate::ScalarExpr;
use crate::plans::ConstantExpr;
use crate::plans::VisitorMut;
use crate::plans::walk_expr_mut;

/// A filter keeps a row only if every conjunct is TRUE. Keep the conjuncts that
/// prove the facts unchanged, and substitute only in the other conjuncts. In
/// particular an equality under OR, NOT, or IS NULL does not establish a fact.
/// `can_rewrite` lets the join rule preserve predicates used as join keys.
pub fn rewrite_filter_constants(
    predicates: &mut [ScalarExpr],
    func_ctx: &FunctionContext,
    can_rewrite: impl Fn(&ScalarExpr) -> bool,
) {
    let mut facts = HashMap::new();
    let mut targets = Vec::new();
    for predicate in predicates.iter_mut().filter(|p| can_rewrite(p)) {
        collect_conjuncts(predicate, &mut facts, &mut targets);
    }
    if facts.is_empty() {
        return;
    }
    for target in targets {
        if let Some(rewritten) = substitute_constants(target, &facts, func_ctx) {
            *target = rewritten;
        }
    }
}

#[recursive::recursive]
fn collect_conjuncts<'a>(
    predicate: &'a mut ScalarExpr,
    facts: &mut HashMap<ColumnBinding, Constant>,
    targets: &mut Vec<&'a mut ScalarExpr>,
) {
    if matches!(&*predicate, ScalarExpr::FunctionCall(call) if matches!(call.func_name.as_str(), "and" | "and_filters"))
    {
        let ScalarExpr::FunctionCall(call) = predicate else {
            unreachable!()
        };
        for arg in &mut call.arguments {
            collect_conjuncts(arg, facts, targets);
        }
        return;
    }
    normalize_comparison(predicate);
    if let Some((column, value)) = constant_fact(predicate) {
        facts.entry(column).or_insert(value);
    } else {
        targets.push(predicate);
    }
}

/// Only normalized equalities can prove a stored value. Logical equality alone
/// is insufficient for floats (signed zero), Interval and TimestampTZ.
fn constant_fact(predicate: &ScalarExpr) -> Option<(ColumnBinding, Constant)> {
    let ScalarExpr::FunctionCall(call) = predicate else {
        return None;
    };
    let [ScalarExpr::BoundColumnRef(col), literal] = call.arguments.as_slice() else {
        return None;
    };
    let (ScalarExpr::ConstantExpr(c) | ScalarExpr::TypedConstantExpr(c, _)) = literal else {
        return None;
    };
    let ty = col.column.data_type.remove_nullable_ref();
    if call.func_name != "eq"
        || c.value.is_null()
        || literal.data_type().remove_nullable_ref() != ty
    {
        return None;
    }
    match ty {
        DataType::Number(n) if n.is_integer() => (),
        DataType::Decimal(_)
        | DataType::Boolean
        | DataType::String
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz => (),
        DataType::Array(_) if matches!(&c.value, Scalar::Array(values) if values.len() == 0) => (),
        _ => return None,
    }
    Some((col.column.clone(), Constant {
        span: col.span,
        scalar: c.value.clone(),
        data_type: (*col.column.data_type).clone(),
    }))
}

struct SubstituteChecked<F>(F);

impl<F: Fn(&ColumnBinding) -> Option<Constant>> ExprVisitor<ColumnBinding>
    for SubstituteChecked<F>
{
    fn enter_column_ref(
        &mut self,
        col: &ColumnRef<ColumnBinding>,
    ) -> std::result::Result<Option<Expr<ColumnBinding>>, Self::Error> {
        Ok((self.0)(&col.id).map(Expr::Constant))
    }
}

struct SubstituteScalar<'a> {
    facts: &'a HashMap<ColumnBinding, Constant>,
    changed: bool,
}

impl VisitorMut<'_> for SubstituteScalar<'_> {
    fn visit(&mut self, expr: &mut ScalarExpr) -> Result<()> {
        if let ScalarExpr::BoundColumnRef(col) = expr
            && let Some(constant) = self.facts.get(&col.column)
        {
            *expr = ScalarExpr::TypedConstantExpr(
                ConstantExpr {
                    span: col.span,
                    value: constant.scalar.clone(),
                },
                constant.data_type.clone(),
            );
            self.changed = true;
            return Ok(());
        }
        walk_expr_mut(self, expr)
    }
}

fn substitute_constants(
    predicate: &ScalarExpr,
    facts: &HashMap<ColumnBinding, Constant>,
    func_ctx: &FunctionContext,
) -> Option<ScalarExpr> {
    if !predicate.is_deterministic() || predicate.depends_on_other_rows() {
        return None;
    }
    let mut candidate = predicate.clone();
    let mut substitution = SubstituteScalar {
        facts,
        changed: false,
    };
    substitution.visit(&mut candidate).ok()?;
    if !substitution.changed {
        return None;
    }

    // A typed literal preserves the leaf's type, but overload resolution also
    // checks whether an argument contains columns. The candidate must resolve
    // to exactly the tree obtained by replacing leaves in the original checked
    // expression, without changing any calls, casts, or return types.
    let original = predicate.as_expr().ok()?;
    let expected = visit_expr(
        &original,
        &mut SubstituteChecked(|col: &ColumnBinding| facts.get(col).cloned()),
    )
    .unwrap()?;
    if candidate.as_expr().ok()? != expected {
        return None;
    }

    // A pushed predicate can run before its guard, including on inputs the guard
    // would reject. Do not introduce or hide errors on those inputs.
    total_domain(&original, func_ctx)?;
    total_domain(&expected, func_ctx)?;
    Some(candidate)
}

#[recursive::recursive]
fn total_domain(expr: &Expr<ColumnBinding>, func_ctx: &FunctionContext) -> Option<Domain> {
    match expr {
        Expr::Constant(c) => Some(c.scalar.as_ref().domain(&c.data_type)),
        Expr::ColumnRef(c) => Some(Domain::full(&c.data_type)),
        Expr::Cast(cast) => FoldRules::cast_domain(
            func_ctx,
            &BUILTIN_FUNCTIONS,
            cast.expr.data_type(),
            &cast.dest_type,
            cast.is_try,
            &total_domain(&cast.expr, func_ctx)?,
        ),
        Expr::FunctionCall(call) => {
            let FunctionEval::Scalar { calc_domain, .. } = &call.function.eval else {
                return None;
            };
            let domains = call
                .args
                .iter()
                .map(|arg| total_domain(arg, func_ctx))
                .collect::<Option<Vec<_>>>()?;
            // Use the declared domain directly. In particular, do not use
            // monotonicity on the interval endpoints as proof of no errors.
            match calc_domain.domain_eval(func_ctx, &domains) {
                FunctionDomain::Domain(domain) => Some(domain),
                FunctionDomain::Full => Some(Domain::full(&call.return_type)),
                FunctionDomain::MayThrow | FunctionDomain::MayThrowDomain(_) => None,
            }
        }
        Expr::LambdaFunctionCall(_) => None,
    }
}
