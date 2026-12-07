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

//! Literals as parameters of a cached plan.
//!
//! A statement that differs from a cached one only in some literals, such as
//!
//! ```sql
//! SELECT * FROM t WHERE id = 42
//! SELECT id FROM t ORDER BY cosine_distance(embedding, [0.1, 0.2, ...]::VECTOR(768)) LIMIT 10
//! ```
//!
//! reuses the cached plan with the literals replaced. A literal is a parameter only where binding
//! and optimization carry its value without looking at it, see [`LiteralParams::extract`]: the
//! value compared with a column, the bounds of `BETWEEN` on a column, and the query vector of a
//! distance function on a column. A literal in any other place stays in the cache key: a `LIKE`
//! pattern, whose value selects how it is bound, `LIMIT`, or a select target, whose text names
//! the output column.
//!
//! The plan keeps a parameter as a constant with the span of the literal: folding a literal into a
//! larger expression gives the constant the span of that expression. So the plan of other values
//! is the cached plan with each constant of a parameter span replaced, see [`replace_params`].
//! Before a plan is cached for parameters, [`replaceable_in`] checks that every parameter is
//! found as such a constant, of a type the literal converts to without loss, in an operator whose
//! expressions are all replaced. Otherwise the plan is cached under the whole statement.

use std::collections::BTreeSet;
use std::sync::Arc;

use databend_common_ast::Range;
use databend_common_ast::Span;
use databend_common_ast::ast::BinaryOperator;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FunctionCall;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::SelectTarget;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TypeName;
use databend_common_ast::ast::UnaryOperator;
use databend_common_catalog::table_context::TableContext;
use databend_common_expression::FoldRules;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::expr::Cast;
use databend_common_expression::expr::Constant;
use databend_common_expression::types::DataType;
use databend_common_expression::types::F32;
use databend_common_expression::types::VectorScalar;
use databend_common_functions::BUILTIN_FUNCTIONS;
use derive_visitor::Drive;
use derive_visitor::DriveMut;
use derive_visitor::Visitor;
use derive_visitor::VisitorMut;

use crate::BindContext;
use crate::Metadata;
use crate::NameResolutionContext;
use crate::TypeChecker;
use crate::optimizer::ir::PExpr;
use crate::plans::ConstantExpr;
use crate::plans::Exchange;
use crate::plans::PhysicalRelOperator;
use crate::plans::Plan;
use crate::plans::ScalarExpr;
use crate::plans::Scan;
use crate::plans::SubqueryExpr;
use crate::plans::VisitorMut as ScalarVisitorMut;

/// The hole a parameter leaves in the statement that keys the cache.
const PARAM_HOLE: &str = "__plan_param";

/// The distance functions whose vector argument is a parameter, as bound by
/// `TypeChecker::try_rewrite_vector_function`.
const VECTOR_DISTANCE_FUNCTIONS: [&str; 3] = ["cosine_distance", "l1_distance", "l2_distance"];

/// A literal of a statement, bound.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Param {
    span: Range,
    /// The span of the array of a query vector, which its cast keeps when it folds.
    inner_span: Option<Range>,
    value: Scalar,
    data_type: DataType,
    /// The query vector of a distance function, which a vector index scan holds as its values.
    is_query_vector: bool,
}

impl Param {
    fn query_vector(&self) -> Option<&[F32]> {
        match &self.value {
            Scalar::Vector(VectorScalar::Float32(values)) if self.is_query_vector => Some(values),
            _ => None,
        }
    }
}

/// The parameters of a statement, and the statement without them, which keys the cache.
pub(crate) struct LiteralParams {
    pub(crate) key: String,
    pub(crate) params: Vec<Param>,
}

impl LiteralParams {
    /// The parameters of `stmt`, bound; `None` when it has none, or when one does not bind to a
    /// constant.
    pub(crate) fn extract(
        stmt: &Statement,
        ctx: Arc<dyn TableContext>,
        name_resolution_ctx: &NameResolutionContext,
        func_ctx: &FunctionContext,
    ) -> Option<Self> {
        // Find a parameter before copying the statement.
        let mut finder = ParamFinder::default();
        stmt.drive(&mut finder);
        if !finder.found {
            return None;
        }

        let mut key_stmt = stmt.clone();
        let mut extractor = ParamExtractor::default();
        key_stmt.drive_mut(&mut extractor);
        let mut checker = KeyStmtChecker::default();
        key_stmt.drive(&mut checker);
        if checker.unsupported || checker.holes != extractor.exprs.len() {
            return None;
        }

        let metadata = Metadata::default_ref();
        let mut params: Vec<Param> = Vec::with_capacity(extractor.exprs.len());
        for (expr, is_query_vector) in extractor.exprs {
            let span = expr.span()?;
            let inner_span = match &expr {
                Expr::Cast { expr, .. } => expr.span(),
                _ => None,
            };
            let mut bind_context = BindContext::new();
            let mut type_checker = TypeChecker::try_create(
                &mut bind_context,
                ctx.clone(),
                name_resolution_ctx,
                metadata.clone(),
                &[],
                false,
            )
            .ok()?;
            let (scalar, _) = *type_checker.resolve(&expr).ok()?;
            let (value, data_type) = scalar.constant_value(func_ctx)?;
            if is_query_vector && !matches!(value, Scalar::Vector(VectorScalar::Float32(_))) {
                return None;
            }
            params.push(Param {
                span,
                inner_span,
                value,
                data_type,
                is_query_vector,
            });
        }
        // A literal bound twice, as a rewrite of the statement may copy one, is one parameter;
        // its copies share its span.
        let mut spans = BTreeSet::new();
        params.retain(|param| spans.insert(param.span));

        let types = params
            .iter()
            .map(|param| param.data_type.to_string())
            .collect::<Vec<_>>()
            .join(",");
        Some(Self {
            key: format!("params:{types}\0{key_stmt}"),
            params,
        })
    }
}

fn is_vector_distance_function(name: &str) -> bool {
    VECTOR_DISTANCE_FUNCTIONS
        .iter()
        .any(|function| function.eq_ignore_ascii_case(name))
}

fn is_column(expr: &Expr) -> bool {
    matches!(expr, Expr::ColumnRef { .. })
}

/// A number or string literal, optionally signed.
fn is_scalar_literal(expr: &Expr) -> bool {
    let is_number = |expr: &Expr| {
        matches!(expr, Expr::Literal {
            value: Literal::UInt64(_) | Literal::Float64(_) | Literal::Decimal256 { .. },
            ..
        })
    };
    match expr {
        Expr::Literal {
            value: Literal::String(_),
            ..
        } => true,
        Expr::UnaryOp {
            op: UnaryOperator::Minus | UnaryOperator::Plus,
            expr,
            ..
        } => is_number(expr),
        expr => is_number(expr),
    }
}

/// `[c1, c2, ...]::VECTOR(n)` of numbers.
fn is_vector_literal(expr: &Expr) -> bool {
    let Expr::Cast {
        expr: array,
        target_type: TypeName::Vector(_),
        ..
    } = expr
    else {
        return false;
    };
    let Expr::Array { exprs, .. } = array.as_ref() else {
        return false;
    };
    !exprs.is_empty()
        && exprs.iter().all(|expr| {
            is_scalar_literal(expr)
                && !matches!(expr, Expr::Literal {
                    value: Literal::String(_),
                    ..
                })
        })
}

fn is_comparison(op: &BinaryOperator) -> bool {
    matches!(
        op,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::Lte
            | BinaryOperator::Gt
            | BinaryOperator::Gte
    )
}

/// The child of an expression that is a parameter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ParamSlot {
    /// An operand of a comparison with a column.
    ComparisonLeft,
    ComparisonRight,
    /// A bound of `BETWEEN` on a column.
    BetweenLow,
    BetweenHigh,
    /// The query vector of a distance function on a column.
    QueryVectorFirstArg,
    QueryVectorSecondArg,
}

impl ParamSlot {
    fn is_query_vector(self) -> bool {
        matches!(self, Self::QueryVectorFirstArg | Self::QueryVectorSecondArg)
    }

    /// The child of `expr` in this slot.
    fn child_mut(self, expr: &mut Expr) -> Option<&mut Expr> {
        match (self, expr) {
            (Self::ComparisonLeft, Expr::BinaryOp { left, .. }) => Some(left),
            (Self::ComparisonRight, Expr::BinaryOp { right, .. }) => Some(right),
            (Self::BetweenLow, Expr::Between { low, .. }) => Some(low),
            (Self::BetweenHigh, Expr::Between { high, .. }) => Some(high),
            (Self::QueryVectorFirstArg, Expr::FunctionCall { func, .. }) => func.args.first_mut(),
            (Self::QueryVectorSecondArg, Expr::FunctionCall { func, .. }) => func.args.get_mut(1),
            _ => None,
        }
    }
}

/// The parameters among the children of `expr`.
fn params_of(expr: &Expr) -> Vec<ParamSlot> {
    match expr {
        Expr::BinaryOp {
            op, left, right, ..
        } if is_comparison(op) => match (left.as_ref(), right.as_ref()) {
            (left, right) if is_column(left) && is_scalar_literal(right) => {
                vec![ParamSlot::ComparisonRight]
            }
            (left, right) if is_scalar_literal(left) && is_column(right) => {
                vec![ParamSlot::ComparisonLeft]
            }
            _ => vec![],
        },
        Expr::Between {
            expr, low, high, ..
        } if is_column(expr) => [(low, ParamSlot::BetweenLow), (high, ParamSlot::BetweenHigh)]
            .into_iter()
            .filter(|(bound, _)| is_scalar_literal(bound))
            .map(|(_, slot)| slot)
            .collect(),
        Expr::FunctionCall { func, .. } => query_vector_of(func).into_iter().collect(),
        _ => vec![],
    }
}

/// The query vector argument of a distance function whose other argument is a column.
fn query_vector_of(func: &FunctionCall) -> Option<ParamSlot> {
    if !is_vector_distance_function(&func.name.name)
        || func.distinct
        || !func.params.is_empty()
        || !func.order_by.is_empty()
        || func.filter.is_some()
        || func.window.is_some()
        || func.lambda.is_some()
    {
        return None;
    }
    match func.args.as_slice() {
        [left, vector] if is_column(left) && is_vector_literal(vector) => {
            Some(ParamSlot::QueryVectorSecondArg)
        }
        [vector, right] if is_vector_literal(vector) && is_column(right) => {
            Some(ParamSlot::QueryVectorFirstArg)
        }
        _ => None,
    }
}

/// A literal of a select target is not a parameter: an output column without an alias is named
/// after the text of its expression.
#[derive(Default, Visitor)]
#[visitor(Expr(enter), SelectTarget)]
struct ParamFinder {
    select_targets: usize,
    found: bool,
}

impl ParamFinder {
    fn enter_select_target(&mut self, _target: &SelectTarget) {
        self.select_targets += 1;
    }

    fn exit_select_target(&mut self, _target: &SelectTarget) {
        self.select_targets -= 1;
    }

    fn enter_expr(&mut self, expr: &Expr) {
        self.found |= self.select_targets == 0 && !params_of(expr).is_empty();
    }
}

/// Replaces each parameter with a hole.
#[derive(Default, VisitorMut)]
#[visitor(Expr(enter), SelectTarget)]
struct ParamExtractor {
    select_targets: usize,
    exprs: Vec<(Expr, bool)>,
}

impl ParamExtractor {
    fn enter_select_target(&mut self, _target: &mut SelectTarget) {
        self.select_targets += 1;
    }

    fn exit_select_target(&mut self, _target: &mut SelectTarget) {
        self.select_targets -= 1;
    }

    fn enter_expr(&mut self, expr: &mut Expr) {
        if self.select_targets > 0 {
            return;
        }
        for slot in params_of(expr) {
            let Some(param) = slot.child_mut(expr) else {
                continue;
            };
            let span = param.span();
            let param = std::mem::replace(param, Expr::Hole {
                span,
                name: PARAM_HOLE.to_string(),
            });
            self.exprs.push((param, slot.is_query_vector()));
        }
    }
}

/// Counts the holes of the parameters, and finds any other hole.
#[derive(Default, Visitor)]
#[visitor(Expr(enter))]
struct KeyStmtChecker {
    holes: usize,
    unsupported: bool,
}

impl KeyStmtChecker {
    fn enter_expr(&mut self, expr: &Expr) {
        match expr {
            Expr::Hole { name, .. } if name == PARAM_HOLE => self.holes += 1,
            Expr::Hole { .. } | Expr::Placeholder { .. } => self.unsupported = true,
            _ => {}
        }
    }
}

/// Whether `from` converts to `to` without loss, so that the constant of type `to` a literal of
/// type `from` is bound to determines the literal.
fn converts_without_loss(from: &DataType, to: &DataType) -> bool {
    let to = to.remove_nullable();
    match (from, &to) {
        (from, to) if from == to => true,
        (DataType::Number(from), DataType::Number(to)) => from.can_lossless_cast_to(*to),
        (DataType::Number(from), DataType::Decimal(to)) => from
            .get_decimal_properties()
            .is_some_and(|from| from.precision() - from.scale() <= to.precision() - to.scale()),
        (DataType::Decimal(from), DataType::Decimal(to)) => {
            from.scale() <= to.scale()
                && from.precision() - from.scale() <= to.precision() - to.scale()
        }
        _ => false,
    }
}

/// `value` of `from` cast to `to`, as an implicit cast of binding does.
fn cast_value(
    func_ctx: &FunctionContext,
    value: &Scalar,
    from: &DataType,
    to: &DataType,
) -> Option<Scalar> {
    if from == to {
        return Some(value.clone());
    }
    let cast: databend_common_expression::Expr<usize> = Cast {
        span: None,
        is_try: false,
        expr: Box::new(
            Constant {
                span: None,
                scalar: value.clone(),
                data_type: from.clone(),
            }
            .into(),
        ),
        dest_type: to.clone(),
    }
    .into();
    FoldRules::eval_constant(func_ctx, &BUILTIN_FUNCTIONS, &cast)
}

/// Whether the plan of other values of `params` is `plan` with them replaced, see the module
/// documentation.
pub(crate) fn replaceable_in(plan: &Plan, params: &[Param], func_ctx: &FunctionContext) -> bool {
    let Plan::Query {
        s_expr, metadata, ..
    } = plan
    else {
        return false;
    };
    let Ok(planned) = s_expr.planned() else {
        return false;
    };
    {
        let metadata = metadata.read();
        // The constants of a materialized view or of a policy are bound from another text,
        // whose spans may be those of the parameters; the computed columns too. A materialized
        // view also answers only the values its definition covers. No other text is bound into
        // a cached plan: a statement that reads a view or calls a user-defined function is not
        // cached.
        if metadata.has_materialized_view_candidates()
            || metadata.tables().iter().any(|table| {
                let table = table.table();
                table.get_table_info().meta.has_security_policy()
                    || table
                        .schema()
                        .fields()
                        .iter()
                        .any(|field| field.computed_expr().is_some())
            })
        {
            return false;
        }
    }
    let mut replacer = ParamReplacer::new(params, params, func_ctx, true);
    replacer
        .replace_expr(planned.expr())
        .is_ok_and(|_| !replacer.unsupported && replacer.counts.iter().all(|count| *count > 0))
}

/// The plan `expr` of the values `from`, with them replaced by `to`; `None` if one of `to` does not
/// convert to the type of its constant. The plan must be one `from` is [`replaceable_in`].
pub(crate) fn replace_params(
    expr: &PExpr,
    from: &[Param],
    to: &[Param],
    func_ctx: &FunctionContext,
) -> Option<PExpr> {
    let mut replacer = ParamReplacer::new(from, to, func_ctx, false);
    let replaced = replacer.replace_expr(expr).ok()?;
    if replacer.unsupported || replacer.counts.contains(&0) {
        return None;
    }
    Some(replaced.unwrap_or_else(|| expr.clone()))
}

/// Error of a replacement, which falls back to planning.
struct Unsupported;

struct ParamReplacer<'a> {
    from: &'a [Param],
    to: &'a [Param],
    func_ctx: &'a FunctionContext,
    /// Checks that `from` are replaceable, see [`replaceable_in`].
    verify: bool,
    counts: Vec<usize>,
    unsupported: bool,
}

impl<'a> ParamReplacer<'a> {
    fn new(
        from: &'a [Param],
        to: &'a [Param],
        func_ctx: &'a FunctionContext,
        verify: bool,
    ) -> Self {
        Self {
            from,
            to,
            func_ctx,
            verify,
            counts: vec![0; from.len()],
            unsupported: from.len() != to.len()
                || from
                    .iter()
                    .zip(to)
                    .any(|(from, to)| from.data_type != to.data_type),
        }
    }

    fn param_of(&self, span: Span) -> Option<usize> {
        let span = span?;
        self.from
            .iter()
            .position(|param| param.span == span || param.inner_span == Some(span))
    }

    /// The expression with the parameters replaced; `None` when it holds none.
    #[recursive::recursive]
    fn replace_expr(&mut self, expr: &PExpr) -> Result<Option<PExpr>, Unsupported> {
        let mut changed = false;
        let mut children = Vec::with_capacity(expr.children.len());
        for child in &expr.children {
            match self.replace_expr(child)? {
                Some(child) => {
                    changed = true;
                    children.push(Arc::new(child));
                }
                None => children.push(child.clone()),
            }
        }
        let plan = match self.replace_operator(expr.plan())? {
            Some(plan) => {
                changed = true;
                Arc::new(plan)
            }
            None => expr.plan.clone(),
        };
        // The statistics and properties do not depend on the values.
        Ok(changed.then(|| PExpr {
            plan,
            children,
            state: expr.state.clone(),
        }))
    }

    /// The operator with the parameters replaced; `None` when it holds none.
    fn replace_operator(
        &mut self,
        plan: &PhysicalRelOperator,
    ) -> Result<Option<PhysicalRelOperator>, Unsupported> {
        let before = self.counts.iter().sum::<usize>();
        let plan = match plan {
            PhysicalRelOperator::Scan(scan) => {
                let mut scan = scan.clone();
                self.replace_scan(&mut scan)?;
                PhysicalRelOperator::Scan(scan)
            }
            PhysicalRelOperator::EvalScalar(eval) => {
                let mut eval = eval.clone();
                for item in &mut eval.items {
                    self.replace_scalar(&mut item.scalar)?;
                }
                PhysicalRelOperator::EvalScalar(eval)
            }
            PhysicalRelOperator::Filter(filter) => {
                let mut filter = filter.clone();
                self.replace_scalars(&mut filter.predicates)?;
                PhysicalRelOperator::Filter(filter)
            }
            PhysicalRelOperator::Aggregate(aggregate) => {
                let mut aggregate = aggregate.clone();
                for item in aggregate
                    .aggregate
                    .group_items
                    .iter_mut()
                    .chain(aggregate.aggregate.aggregate_functions.iter_mut())
                {
                    self.replace_scalar(&mut item.scalar)?;
                }
                PhysicalRelOperator::Aggregate(aggregate)
            }
            PhysicalRelOperator::Join(join) if join.spatial_join.is_none() => {
                let mut join = join.clone();
                for condition in &mut join.equi_conditions {
                    self.replace_scalar(&mut condition.left)?;
                    self.replace_scalar(&mut condition.right)?;
                }
                self.replace_scalars(&mut join.non_equi_conditions)?;
                for filter in &mut join.runtime_filters {
                    self.replace_scalar(&mut filter.probe_key)?;
                    self.replace_scalar(&mut filter.build_key)?;
                }
                PhysicalRelOperator::Join(join)
            }
            PhysicalRelOperator::Exchange(exchange) => {
                let mut exchange = exchange.clone();
                if let Exchange::NodeToNodeHash(keys) | Exchange::GlobalHash(keys) = &mut exchange {
                    self.replace_scalars(keys)?;
                }
                PhysicalRelOperator::Exchange(exchange)
            }
            PhysicalRelOperator::Sort(sort) if sort.window_partition.is_none() => return Ok(None),
            PhysicalRelOperator::Limit(_) | PhysicalRelOperator::TopN(_) => return Ok(None),
            plan => {
                // Any other operator is kept as it is, so it must hold no parameter.
                if self.verify {
                    let plan = format!("{plan:?}");
                    if self.from.iter().any(|param| {
                        [Some(param.span), param.inner_span]
                            .into_iter()
                            .flatten()
                            .any(|span| plan.contains(&format!("{:?}", Some(span))))
                    }) {
                        self.unsupported = true;
                        return Err(Unsupported);
                    }
                }
                return Ok(None);
            }
        };
        Ok((self.counts.iter().sum::<usize>() > before).then_some(plan))
    }

    fn replace_scan(&mut self, scan: &mut Scan) -> Result<(), Unsupported> {
        if let Some(predicates) = &mut scan.push_down_predicates {
            self.replace_scalars(predicates)?;
        }
        if let Some(predicates) = &mut scan.secure_predicates {
            self.replace_scalars(predicates)?;
        }
        if let Some(prewhere) = &mut scan.prewhere {
            self.replace_scalars(&mut prewhere.predicates)?;
        }
        for filter in &mut scan.runtime_filters {
            self.replace_scalar(&mut filter.probe_key)?;
        }
        if let Some(vector_index) = &mut scan.vector_index {
            let position = self
                .from
                .iter()
                .position(|param| param.query_vector() == Some(&vector_index.query_values));
            if let Some(i) = position {
                let Some(values) = self.to[i].query_vector() else {
                    return Err(Unsupported);
                };
                vector_index.query_values = values.to_vec();
                self.counts[i] += 1;
            }
        }
        Ok(())
    }

    fn replace_scalars(&mut self, scalars: &mut [ScalarExpr]) -> Result<(), Unsupported> {
        scalars
            .iter_mut()
            .try_for_each(|scalar| self.replace_scalar(scalar))
    }

    fn replace_scalar(&mut self, scalar: &mut ScalarExpr) -> Result<(), Unsupported> {
        match scalar {
            ScalarExpr::ConstantExpr(constant) => {
                let data_type = constant.value.as_ref().infer_data_type();
                self.replace_constant(constant, &data_type)
            }
            ScalarExpr::TypedConstantExpr(constant, data_type) => {
                let data_type = data_type.clone();
                self.replace_constant(constant, &data_type)
            }
            scalar => {
                let mut visitor = ScalarParamVisitor {
                    replacer: self,
                    result: Ok(()),
                };
                let _ = ScalarVisitorMut::visit(&mut visitor, scalar);
                visitor.result
            }
        }
    }

    fn replace_constant(
        &mut self,
        constant: &mut ConstantExpr,
        data_type: &DataType,
    ) -> Result<(), Unsupported> {
        let Some(i) = self.param_of(constant.span) else {
            return Ok(());
        };
        let (from, to) = (&self.from[i], &self.to[i]);
        if self.verify
            && (!converts_without_loss(&from.data_type, data_type)
                || cast_value(self.func_ctx, &from.value, &from.data_type, data_type).as_ref()
                    != Some(&constant.value))
        {
            self.unsupported = true;
            return Err(Unsupported);
        }
        constant.value =
            cast_value(self.func_ctx, &to.value, &to.data_type, data_type).ok_or(Unsupported)?;
        self.counts[i] += 1;
        Ok(())
    }
}

/// Replaces the constants nested in a scalar expression.
struct ScalarParamVisitor<'r, 'a> {
    replacer: &'r mut ParamReplacer<'a>,
    result: Result<(), Unsupported>,
}

impl<'s> ScalarVisitorMut<'s> for ScalarParamVisitor<'_, '_> {
    fn visit(&mut self, expr: &'s mut ScalarExpr) -> databend_common_exception::Result<()> {
        if self.result.is_err() {
            return Ok(());
        }
        match expr {
            ScalarExpr::ConstantExpr(_) | ScalarExpr::TypedConstantExpr(..) => {
                self.result = self.replacer.replace_scalar(expr);
                Ok(())
            }
            expr => crate::plans::walk_expr_mut(self, expr),
        }
    }

    fn visit_subquery_expr(
        &mut self,
        _subquery: &'s mut SubqueryExpr,
    ) -> databend_common_exception::Result<()> {
        // A subquery is planned apart and its constants are not visited.
        self.replacer.unsupported = true;
        self.result = Err(Unsupported);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::NumberDataType;

    use super::converts_without_loss;

    #[test]
    fn test_converts_without_loss() {
        let int = |ty| DataType::Number(ty);
        let decimal = |p, s| DataType::Decimal(DecimalSize::new_unchecked(p, s));
        for (from, to) in [
            (int(NumberDataType::UInt8), int(NumberDataType::Int32)),
            (int(NumberDataType::Int8), int(NumberDataType::Int64)),
            (
                int(NumberDataType::UInt8),
                int(NumberDataType::Int32).wrap_nullable(),
            ),
            (int(NumberDataType::UInt16), decimal(10, 2)),
            (decimal(3, 1), decimal(10, 2)),
            (DataType::String, DataType::String.wrap_nullable()),
        ] {
            assert!(converts_without_loss(&from, &to), "{from} to {to}");
        }
        for (from, to) in [
            (int(NumberDataType::Int8), int(NumberDataType::UInt64)),
            (int(NumberDataType::UInt64), int(NumberDataType::Float64)),
            (decimal(3, 1), int(NumberDataType::Int32)),
            (decimal(3, 2), decimal(10, 1)),
            (int(NumberDataType::Float64), int(NumberDataType::Float32)),
            (DataType::String, DataType::Date),
        ] {
            assert!(!converts_without_loss(&from, &to), "{from} to {to}");
        }
    }
}
