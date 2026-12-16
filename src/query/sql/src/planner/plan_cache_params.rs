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
//! pattern, whose value selects how it is bound, `LIMIT`, a select target, whose text names the
//! output column, or a group key, which the other expressions of the statement are matched with.
//!
//! The plan keeps a parameter as a constant with the span of the literal: folding a literal into a
//! larger expression gives the constant the span of that expression. So the plan of other values
//! is the cached plan with each constant of a parameter span replaced, see [`replace_params`].
//! Before a plan is cached for parameters, [`replaceable_in`] checks that every parameter is
//! found as such a constant, of a type the literal converts to without loss, in an operator whose
//! expressions are all replaced. Otherwise the plan is cached under the whole statement.
//!
//! That check finds a literal the optimizer folded away, unless it copied the literal before: it
//! may fold one copy, as `a < 5 AND a < 5`, and keep another. A statement whose filters may be
//! copied so has no parameters, see [`reads_set_operation`], or none in the copied part, see
//! [`ParamExtractor`].
//! A copy that lost its span is found by its value, see [`ParamReplacer::is_value_of_param`].

use std::collections::BTreeSet;
use std::sync::Arc;

use databend_common_ast::Range;
use databend_common_ast::ast::BinaryOperator;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FunctionCall;
use databend_common_ast::ast::GroupBy;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::SelectTarget;
use databend_common_ast::ast::SetExpr;
use databend_common_ast::ast::SetOperation;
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
use crate::planner::semantic::is_vector_distance_function;
use crate::plans::Aggregate;
use crate::plans::ConstantExpr;
use crate::plans::EvalScalar;
use crate::plans::Exchange;
use crate::plans::Filter;
use crate::plans::Join;
use crate::plans::PhysicalAggregate;
use crate::plans::PhysicalRelOperator;
use crate::plans::Plan;
use crate::plans::ScalarExpr;
use crate::plans::Scan;
use crate::plans::SubqueryExpr;
use crate::plans::VisitorMut as ScalarVisitorMut;

/// The hole a parameter leaves in the statement that keys the cache.
const PARAM_HOLE: &str = "__plan_param";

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

    /// The spans a constant of the parameter may have in the plan.
    fn spans(&self) -> impl Iterator<Item = Range> {
        [Some(self.span), self.inner_span].into_iter().flatten()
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
        if reads_set_operation(stmt) {
            return None;
        }
        let mut key_stmt = stmt.clone();
        let mut extractor = ParamExtractor::default();
        key_stmt.drive_mut(&mut extractor);
        if extractor.exprs.is_empty()
            || extractor.unsupported
            || extractor.holes != extractor.exprs.len()
        {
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

/// Whether `stmt` reads the rows of a set operation, as of a subquery or a CTE. A filter on them
/// is copied to each input, where its columns are others: with `SELECT a AS k, a AS m FROM t`,
/// `k < 5 AND m < 5` is one condition, and with another input it is two.
///
/// No filter is on the rows of the set operations that give the rows of `stmt`.
fn reads_set_operation(stmt: &Statement) -> bool {
    #[derive(Default, Visitor)]
    #[visitor(SetOperation(enter))]
    struct SetOperationCounter(usize);

    impl SetOperationCounter {
        fn enter_set_operation(&mut self, _set_operation: &SetOperation) {
            self.0 += 1;
        }
    }

    let Statement::Query(query) = stmt else {
        return true;
    };
    let mut outermost = 0;
    let mut bodies = vec![&query.body];
    while let Some(body) = bodies.pop() {
        match body {
            SetExpr::SetOperation(set_operation) => {
                outermost += 1;
                bodies.extend([&*set_operation.left, &*set_operation.right]);
            }
            SetExpr::Query(query) => bodies.push(&query.body),
            SetExpr::Select(_) | SetExpr::Values { .. } => {}
        }
    }
    let mut counter = SetOperationCounter::default();
    stmt.drive(&mut counter);
    counter.0 > outermost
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

fn is_or(expr: &Expr) -> bool {
    matches!(expr, Expr::BinaryOp {
        op: BinaryOperator::Or,
        ..
    })
}

/// The parameters among the children of `expr`, and whether each is a query vector.
fn params_of(expr: &mut Expr) -> Vec<(&mut Expr, bool)> {
    match expr {
        Expr::BinaryOp {
            op, left, right, ..
        } if is_comparison(op) => {
            if is_column(left) && is_scalar_literal(right) {
                vec![(right.as_mut(), false)]
            } else if is_scalar_literal(left) && is_column(right) {
                vec![(left.as_mut(), false)]
            } else {
                vec![]
            }
        }
        Expr::Between {
            expr, low, high, ..
        } if is_column(expr) => [low, high]
            .into_iter()
            .filter(|bound| is_scalar_literal(bound))
            .map(|bound| (bound.as_mut(), false))
            .collect(),
        Expr::FunctionCall { func, .. } => query_vector_of(func)
            .into_iter()
            .map(|vector| (vector, true))
            .collect(),
        _ => vec![],
    }
}

/// The query vector argument of a distance function whose other argument is a column.
fn query_vector_of(func: &mut FunctionCall) -> Option<&mut Expr> {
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
    match func.args.as_mut_slice() {
        [left, vector] if is_column(left) && is_vector_literal(vector) => Some(vector),
        [vector, right] if is_vector_literal(vector) && is_column(right) => Some(vector),
        _ => None,
    }
}

/// Replaces each parameter with a hole, in one pass of the statement.
///
/// A literal of a select target or of `GROUP BY` is not a parameter. An output column without
/// an alias is named after the text of its expression, and an expression of the statement is
/// valid when it is the same as a group key: `SELECT a = 1 FROM t GROUP BY a = 1` is, and with
/// `GROUP BY a = 2` is not.
///
/// A literal of an `OR` is not one either: above a join, the conditions of an `OR` on one input
/// are copied to a filter of that input, see `extract_or_predicates`.
#[derive(Default, VisitorMut)]
#[visitor(Expr, SelectTarget, GroupBy)]
struct ParamExtractor {
    // How many select targets, `GROUP BY` and `OR` the expression is in.
    kept: usize,
    // The parameters, and whether each is a query vector.
    exprs: Vec<(Expr, bool)>,
    // The holes of the parameters met: an expression is entered before its children, so the
    // hole a parameter left is met after it. Any other one is a hole of the statement.
    holes: usize,
    // The statement has a hole or a placeholder of its own.
    unsupported: bool,
}

impl ParamExtractor {
    fn enter_select_target(&mut self, _target: &mut SelectTarget) {
        self.kept += 1;
    }

    fn exit_select_target(&mut self, _target: &mut SelectTarget) {
        self.kept -= 1;
    }

    fn enter_group_by(&mut self, _group_by: &mut GroupBy) {
        self.kept += 1;
    }

    fn exit_group_by(&mut self, _group_by: &mut GroupBy) {
        self.kept -= 1;
    }

    fn exit_expr(&mut self, expr: &mut Expr) {
        if is_or(expr) {
            self.kept -= 1;
        }
    }

    fn enter_expr(&mut self, expr: &mut Expr) {
        if is_or(expr) {
            self.kept += 1;
        }
        match expr {
            Expr::Hole { name, .. } if name == PARAM_HOLE => self.holes += 1,
            Expr::Hole { .. } | Expr::Placeholder { .. } => self.unsupported = true,
            _ => {}
        }
        if self.kept > 0 {
            return;
        }
        for (param, is_query_vector) in params_of(expr) {
            let span = param.span();
            let param = std::mem::replace(param, Expr::Hole {
                span,
                name: PARAM_HOLE.to_string(),
            });
            self.exprs.push((param, is_query_vector));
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
        .is_ok_and(|_| !replacer.counts.contains(&0))
}

/// The plan `expr` of the values `from`, with them replaced by `to`; `None` if `to` are not
/// literals of the same types, or if one does not convert to the type of its constant. The plan
/// must be one `from` is [`replaceable_in`].
pub(crate) fn replace_params(
    expr: &PExpr,
    from: &[Param],
    to: &[Param],
    func_ctx: &FunctionContext,
) -> Option<PExpr> {
    if from.len() != to.len()
        || from
            .iter()
            .zip(to)
            .any(|(from, to)| from.data_type != to.data_type)
    {
        return None;
    }
    let mut replacer = ParamReplacer::new(from, to, func_ctx, false);
    let replaced = replacer.replace_expr(expr).ok()?;
    if replacer.counts.contains(&0) {
        return None;
    }
    Some(replaced.unwrap_or_else(|| expr.clone()))
}

/// Whether `plan` keeps only the first rows of each window partition.
fn keeps_top_of_partitions(plan: &PhysicalRelOperator) -> bool {
    match plan {
        PhysicalRelOperator::Sort(sort) => sort
            .window_partition
            .as_ref()
            .is_some_and(|partition| partition.top.is_some()),
        PhysicalRelOperator::Window(window) => window.top.is_some(),
        PhysicalRelOperator::WindowGroup(group) => {
            group.windows.iter().any(|window| window.top.is_some())
        }
        _ => false,
    }
}

/// Error of a replacement, which falls back to planning.
struct Unsupported;

struct ParamReplacer<'a> {
    from: &'a [Param],
    to: &'a [Param],
    func_ctx: &'a FunctionContext,
    /// Checks that `from` are replaceable, see [`replaceable_in`].
    verify: bool,
    /// How many constants of each parameter are replaced.
    counts: Vec<usize>,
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
        }
    }

    /// The parameter a constant of `span` is bound from.
    fn param_of(&self, span: Range) -> Option<usize> {
        self.from
            .iter()
            .position(|param| param.spans().any(|param_span| param_span == span))
    }

    /// Whether `constant`, which has no span, may stand for a parameter: `InferFilter` merges the
    /// conditions on equal columns, as `a = 4 AND b = 4` with `a = b`, and clears the span of a
    /// constant that stands for several. Another copy of the literal may still have its span.
    fn is_value_of_param(&self, constant: &ConstantExpr, data_type: &DataType) -> bool {
        self.from.iter().any(|param| {
            cast_value(self.func_ctx, &param.value, &param.data_type, data_type).as_ref()
                == Some(&constant.value)
        })
    }

    /// Whether `plan`, printed, holds a constant of a parameter.
    fn prints_param(&self, plan: &PhysicalRelOperator) -> bool {
        let plan = format!("{plan:?}");
        self.from
            .iter()
            .flat_map(Param::spans)
            .any(|span| plan.contains(&format!("{:?}", Some(span))))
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
        let replaced = match plan {
            PhysicalRelOperator::Scan(_)
            | PhysicalRelOperator::EvalScalar(_)
            | PhysicalRelOperator::Filter(_)
            | PhysicalRelOperator::Aggregate(_)
            | PhysicalRelOperator::Exchange(_) => true,
            PhysicalRelOperator::Join(join) => join.spatial_join.is_none(),
            _ => false,
        };
        if !replaced {
            // A filter on the rank of a window gives the window the rows to keep of each
            // partition, which is the value of a literal without its span.
            if self.verify && keeps_top_of_partitions(plan) {
                return Err(Unsupported);
            }
            // The operator is kept as it is, so it must hold no parameter. These hold no
            // constant.
            let holds_no_constant = match plan {
                PhysicalRelOperator::Sort(sort) => sort.window_partition.is_none(),
                PhysicalRelOperator::Limit(_) | PhysicalRelOperator::TopN(_) => true,
                _ => false,
            };
            if self.verify && !holds_no_constant && self.prints_param(plan) {
                return Err(Unsupported);
            }
            return Ok(None);
        }

        // Each operator is taken apart field by field, so that a field added to it does not
        // compile until it is replaced or ignored here: a constant left as it is would give the
        // plan of other values the rows of these.
        let before = self.counts.iter().sum::<usize>();
        let mut plan = plan.clone();
        match &mut plan {
            PhysicalRelOperator::Scan(scan) => self.replace_scan(scan)?,
            PhysicalRelOperator::EvalScalar(EvalScalar { items }) => {
                for item in items {
                    self.replace_scalar(&mut item.scalar)?;
                }
            }
            PhysicalRelOperator::Filter(Filter { predicates }) => {
                self.replace_scalars(predicates)?
            }
            PhysicalRelOperator::Aggregate(PhysicalAggregate {
                mode: _,
                aggregate:
                    Aggregate {
                        group_items,
                        aggregate_functions,
                        from_distinct: _,
                        rank_limit: _,
                        grouping_sets: _,
                        adaptive_topk_count: _,
                    },
            }) => {
                for item in group_items.iter_mut().chain(aggregate_functions) {
                    self.replace_scalar(&mut item.scalar)?;
                }
            }
            PhysicalRelOperator::Join(Join {
                equi_conditions,
                non_equi_conditions,
                runtime_filters,
                join_type: _,
                marker_index: _,
                from_correlated_subquery: _,
                is_lateral: _,
                single_to_inner: _,
                build_side_cache_info: _,
                // Not a spatial join, see above.
                spatial_join: _,
            }) => {
                for condition in equi_conditions {
                    self.replace_scalar(&mut condition.left)?;
                    self.replace_scalar(&mut condition.right)?;
                }
                self.replace_scalars(non_equi_conditions)?;
                for filter in runtime_filters {
                    self.replace_scalar(&mut filter.probe_key)?;
                    self.replace_scalar(&mut filter.build_key)?;
                }
            }
            PhysicalRelOperator::Exchange(
                Exchange::NodeToNodeHash(keys) | Exchange::GlobalHash(keys),
            ) => self.replace_scalars(keys)?,
            _ => {}
        }
        Ok((self.counts.iter().sum::<usize>() > before).then_some(plan))
    }

    fn replace_scan(&mut self, scan: &mut Scan) -> Result<(), Unsupported> {
        let Scan {
            push_down_predicates,
            secure_predicates,
            prewhere,
            runtime_filters,
            vector_index,
            // The text of a search is not a parameter.
            inverted_index: _,
            table_index: _,
            columns: _,
            limit: _,
            order_by: _,
            change_type: _,
            update_stream_columns: _,
            is_lazy_table: _,
            sample: _,
            scan_id: _,
            statistics: _,
        } = scan;
        for predicates in [push_down_predicates, secure_predicates]
            .into_iter()
            .flatten()
        {
            self.replace_scalars(predicates)?;
        }
        if let Some(prewhere) = prewhere {
            self.replace_scalars(&mut prewhere.predicates)?;
        }
        for filter in runtime_filters {
            self.replace_scalar(&mut filter.probe_key)?;
        }
        if let Some(vector_index) = vector_index {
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
        let mut visitor = ScalarParamVisitor {
            replacer: self,
            result: Ok(()),
        };
        let _ = ScalarVisitorMut::visit(&mut visitor, scalar);
        visitor.result
    }

    fn replace_constant(
        &mut self,
        constant: &mut ConstantExpr,
        data_type: &DataType,
    ) -> Result<(), Unsupported> {
        let Some(i) = constant.span.and_then(|span| self.param_of(span)) else {
            if self.verify && constant.span.is_none() && self.is_value_of_param(constant, data_type)
            {
                return Err(Unsupported);
            }
            return Ok(());
        };
        let (from, to) = (&self.from[i], &self.to[i]);
        if self.verify
            && (!converts_without_loss(&from.data_type, data_type)
                || cast_value(self.func_ctx, &from.value, &from.data_type, data_type).as_ref()
                    != Some(&constant.value))
        {
            return Err(Unsupported);
        }
        constant.value =
            cast_value(self.func_ctx, &to.value, &to.data_type, data_type).ok_or(Unsupported)?;
        self.counts[i] += 1;
        Ok(())
    }
}

/// Replaces the constants of a scalar expression.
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
            ScalarExpr::ConstantExpr(constant) => {
                let data_type = constant.value.as_ref().infer_data_type();
                self.result = self.replacer.replace_constant(constant, &data_type);
                Ok(())
            }
            // Walking the expression would not give the type of the constant.
            ScalarExpr::TypedConstantExpr(constant, data_type) => {
                self.result = self.replacer.replace_constant(constant, data_type);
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
