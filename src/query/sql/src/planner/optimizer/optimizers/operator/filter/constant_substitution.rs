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
use indexmap::IndexMap;

use super::normalize_comparison::normalize_comparison;
use crate::ColumnBinding;
use crate::ScalarExpr;
use crate::plans::ConstantExpr;
use crate::plans::VisitorMut;
use crate::plans::walk_expr_mut;

type Facts = IndexMap<ColumnBinding, Constant>;

/// Collect all conjuncts before rewriting any of them. Join keys excluded by
/// `can_rewrite` are neither sources nor targets of substitutions.
pub fn rewrite_filter_constants(
    predicates: &mut [ScalarExpr],
    func_ctx: &FunctionContext,
    can_rewrite: impl Fn(&ScalarExpr) -> bool,
) {
    let mut facts = Facts::new();
    let mut targets = Vec::new();
    for predicate in predicates.iter_mut().filter(|p| can_rewrite(p)) {
        collect_conjuncts(predicate, &mut facts, &mut targets);
    }
    for target in targets {
        // Substituting an outer fact in one arm can change whether a later
        // arm runs on rows rejected by the outer guard. Check the entire OR.
        if !facts.is_empty()
            && matches!(&*target, ScalarExpr::FunctionCall(call) if matches!(call.func_name.as_str(), "or" | "or_filters"))
            && !safe_to_short_circuit(target, func_ctx)
        {
            continue;
        }
        rewrite_target(target, &mut facts, func_ctx);
    }
}

fn safe_to_short_circuit(expr: &ScalarExpr, func_ctx: &FunctionContext) -> bool {
    expr.is_deterministic()
        && !expr.depends_on_other_rows()
        && expr
            .as_expr()
            .ok()
            .and_then(|expr| total_domain(&expr, func_ctx))
            .is_some()
}

/// In a filter only TRUE matters. Each OR arm may therefore assume its own
/// conjuncts, but NOT, IS NULL and other consumers can distinguish FALSE from
/// NULL. Treat them as opaque targets that may only use inherited facts.
#[recursive::recursive]
fn rewrite_target(target: &mut ScalarExpr, facts: &mut Facts, func_ctx: &FunctionContext) {
    if let ScalarExpr::FunctionCall(call) = target
        && matches!(call.func_name.as_str(), "or" | "or_filters")
    {
        let inherited = facts.len();
        let mut targets = Vec::new();
        for arm in &mut call.arguments {
            // A lone equality cannot help another conjunct, but can itself
            // consume a fact from the parent. Avoid normalizing large OR lists.
            if !is_conjunction(arm) {
                rewrite_target(arm, facts, func_ctx);
                continue;
            }
            // Rewriting a conjunct before its guard may change which siblings
            // short-circuit. Do not expose an error or a volatile evaluation.
            if inherited == 0 && !safe_to_short_circuit(arm, func_ctx) {
                continue;
            }
            collect_conjuncts(arm, facts, &mut targets);
            for child in targets.drain(..) {
                rewrite_target(child, facts, func_ctx);
            }
            // collect_conjuncts only appends new bindings, never overwrites.
            facts.truncate(inherited);
        }
    } else if !facts.is_empty()
        && let Some(rewritten) = substitute_constants(target, facts, func_ctx)
    {
        *target = rewritten;
    }
}

fn is_conjunction(expr: &ScalarExpr) -> bool {
    matches!(expr, ScalarExpr::FunctionCall(call) if matches!(call.func_name.as_str(), "and" | "and_filters"))
}

#[recursive::recursive]
fn collect_conjuncts<'a>(
    predicate: &'a mut ScalarExpr,
    facts: &mut Facts,
    targets: &mut Vec<&'a mut ScalarExpr>,
) {
    if is_conjunction(predicate) {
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
    facts: &'a Facts,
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
    facts: &Facts,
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
            // Filter combinators are evaluated specially; their registered
            // domain callbacks are unreachable. All children are total here.
            if matches!(
                call.function.signature.name.as_str(),
                "and_filters" | "or_filters"
            ) {
                return Some(Domain::full(&call.return_type));
            }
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
