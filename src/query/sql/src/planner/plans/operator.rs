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

use std::clone::Share;
use std::sync::Arc;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use educe::Educe;
use enum_as_inner::EnumAsInner;

use super::MutationSource;
use super::SubqueryExpr;
use crate::ColumnSet;
use crate::ScalarExpr;
use crate::impl_match_rel_op;
use crate::impl_try_from_rel_operator;
use crate::match_rel_op;
use crate::optimizer::ir::PhysicalProperty;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::RelationalProperty;
use crate::optimizer::ir::RequiredProperty;
use crate::optimizer::ir::StatContext;
use crate::optimizer::ir::StatInfo;
use crate::plans::Aggregate;
use crate::plans::AsyncFunction;
use crate::plans::CacheScan;
use crate::plans::ConstantTableScan;
use crate::plans::DummyTableScan;
use crate::plans::EvalScalar;
use crate::plans::Exchange;
use crate::plans::ExpressionScan;
use crate::plans::Filter;
use crate::plans::Join;
use crate::plans::Limit;
use crate::plans::MaterializedCTE;
use crate::plans::MaterializedCTERef;
use crate::plans::Mutation;
use crate::plans::OptimizeCompactBlock as CompactBlock;
use crate::plans::PhysicalAggregate;
use crate::plans::PhysicalJoin;
use crate::plans::ProjectSet;
use crate::plans::Scan;
use crate::plans::Sort;
use crate::plans::TopN;
use crate::plans::Udf;
use crate::plans::UnionAll;
use crate::plans::Window;
use crate::plans::WindowGroup;
use crate::plans::r_cte_scan::RecursiveCteScan;
use crate::plans::sequence::Sequence;

pub(crate) fn derive_outer_columns<'a, I>(
    mut outer_columns: ColumnSet,
    available_columns: &ColumnSet,
    scalar_exprs: I,
) -> ColumnSet
where
    I: IntoIterator<Item = &'a ScalarExpr>,
{
    let mut scalar_columns = ColumnSet::new();
    for scalar in scalar_exprs {
        scalar.collect_used_columns(&mut scalar_columns);
    }
    scalar_columns.retain(|column| !available_columns.contains(column));
    outer_columns.extend(scalar_columns);
    outer_columns
}

pub trait Operator {
    /// Get relational operator kind
    fn rel_op(&self) -> RelOp;

    /// Get arity of this operator
    fn arity(&self) -> usize {
        1
    }

    fn scalar_expr_iter(&self) -> Box<dyn Iterator<Item = &ScalarExpr> + '_> {
        Box::new(std::iter::empty())
    }

    fn derive_outer_columns(
        &self,
        outer_columns: ColumnSet,
        available_columns: &ColumnSet,
    ) -> ColumnSet {
        derive_outer_columns(outer_columns, available_columns, self.scalar_expr_iter())
    }

    /// Derive relational property
    fn derive_relational_prop(&self, _rel_expr: &RelExpr) -> Result<Arc<RelationalProperty>> {
        Ok(Arc::new(RelationalProperty::default()))
    }

    /// Derive statistics information
    fn derive_stats(&self, _rel_expr: &RelExpr, _stat_ctx: &StatContext) -> Result<Arc<StatInfo>> {
        Ok(Arc::new(StatInfo::default()))
    }
}

/// Execution properties, separate from the relation's semantics and statistics.
/// Logical-only operator types do not need to implement this capability.
///
/// ```compile_fail
/// use databend_common_sql::optimizer::ir::RelExpr;
/// use databend_common_sql::plans::Operator;
///
/// fn derive_execution_property(op: &impl Operator, inputs: &RelExpr<'_>) {
///     op.derive_physical_prop(inputs);
/// }
/// ```
pub trait PhysicalOperator: Operator {
    /// Derive physical property
    fn derive_physical_prop(&self, rel_expr: &RelExpr) -> Result<PhysicalProperty> {
        rel_expr.derive_physical_prop_child(0)
    }

    /// Compute required property for child with index `child_index`
    fn compute_required_prop_child(
        &self,
        _ctx: Arc<dyn TableContext>,
        _rel_expr: &RelExpr,
        _child_index: usize,
        required: &RequiredProperty,
    ) -> Result<RequiredProperty> {
        Ok(required.clone())
    }

    /// Enumerate all possible combinations of required property for children
    fn compute_required_prop_children(
        &self,
        _ctx: Arc<dyn TableContext>,
        _rel_expr: &RelExpr,
        _required: &RequiredProperty,
    ) -> Result<Vec<Vec<RequiredProperty>>> {
        Ok(vec![vec![RequiredProperty::default(); self.arity()]])
    }
}

/// Relational operator
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum RelOp {
    Scan,
    Join,
    EvalScalar,
    Filter,
    Aggregate,
    Sort,
    Limit,
    TopN,
    Exchange,
    UnionAll,
    DummyTableScan,
    Window,
    WindowGroup,
    ProjectSet,
    ConstantTableScan,
    ExpressionScan,
    CacheScan,
    Udf,
    Udaf,
    AsyncFunction,
    RecursiveCteScan,
    MergeInto,
    CompactBlock,
    MutationSource,
    MaterializedCTE,
    MaterializeCTERef,
    Sequence,
}

/// Logical operators; execution channels belong only to PhysicalRelOperator.
#[derive(Educe, EnumAsInner)]
#[educe(
    PartialEq(bound = false, attrs = "#[recursive::recursive]"),
    Eq,
    Hash(bound = false, attrs = "#[recursive::recursive]"),
    Clone(bound = false, attrs = "#[recursive::recursive]"),
    Debug(bound = false, attrs = "#[recursive::recursive]")
)]
pub enum RelOperator {
    Scan(Scan),
    Join(Join),
    EvalScalar(EvalScalar),
    Filter(Filter),
    Aggregate(Aggregate),
    Sort(Sort),
    Limit(Limit),
    TopN(TopN),
    UnionAll(UnionAll),
    DummyTableScan(DummyTableScan),
    Window(Window),
    WindowGroup(WindowGroup),
    ProjectSet(ProjectSet),
    ConstantTableScan(ConstantTableScan),
    ExpressionScan(ExpressionScan),
    CacheScan(CacheScan),
    Udf(Udf),
    RecursiveCteScan(RecursiveCteScan),
    AsyncFunction(AsyncFunction),
    Mutation(Mutation),
    CompactBlock(CompactBlock),
    MutationSource(MutationSource),
    MaterializedCTE(MaterializedCTE),
    MaterializedCTERef(MaterializedCTERef),
    Sequence(Sequence),
}

impl RelOperator {
    pub fn has_subquery(&self) -> bool {
        let mut iter = self.scalar_expr_iter();
        iter.any(|expr| expr.has_subquery())
    }

    pub fn collect_subquery(&self) -> Vec<SubqueryExpr> {
        let mut subqueries = Vec::new();
        for scalar in self.scalar_expr_iter() {
            scalar.collect_subquery(&mut subqueries);
        }
        subqueries
    }
}

impl Operator for RelOperator {
    fn rel_op(&self) -> RelOp {
        match_rel_op!(self, rel_op)
    }

    fn arity(&self) -> usize {
        match_rel_op!(self, arity)
    }

    fn scalar_expr_iter(&self) -> Box<dyn Iterator<Item = &ScalarExpr> + '_> {
        match_rel_op!(self, scalar_expr_iter)
    }

    fn derive_relational_prop(&self, rel_expr: &RelExpr) -> Result<Arc<RelationalProperty>> {
        match_rel_op!(self, derive_relational_prop(rel_expr))
    }

    fn derive_stats(&self, rel_expr: &RelExpr, stat_ctx: &StatContext) -> Result<Arc<StatInfo>> {
        match_rel_op!(self, derive_stats(rel_expr, stat_ctx))
    }
}

impl RelOperator {
    /// Derive required columns for each child of this logical operator given `parent_required`.
    /// Mirrors `PhysicalRelOperator::derive_children_required_columns` so logical optimizers
    /// (DPhyp, `RuleCommuteJoin`) can compute accurate projected row widths.
    pub fn derive_children_required_columns(
        &self,
        arity: usize,
        parent_required: &ColumnSet,
    ) -> Vec<ColumnSet> {
        if arity == 0 {
            return vec![];
        }

        let mut child_required: Vec<ColumnSet> =
            (0..arity).map(|_| parent_required.clone()).collect();

        match self {
            RelOperator::EvalScalar(eval_scalar) => {
                let req = &mut child_required[0];
                for item in &eval_scalar.items {
                    if parent_required.contains(&item.index) {
                        item.scalar.collect_used_columns(req);
                    }
                }
            }
            RelOperator::Filter(filter) => {
                let req = &mut child_required[0];
                for predicate in &filter.predicates {
                    predicate.collect_used_columns(req);
                }
            }
            RelOperator::Aggregate(agg) => {
                let req = &mut child_required[0];
                for item in &agg.group_items {
                    req.insert(item.index);
                    item.scalar.collect_used_columns(req);
                }
                for item in &agg.aggregate_functions {
                    if parent_required.contains(&item.index) {
                        item.scalar.collect_used_columns(req);
                    }
                }
            }
            RelOperator::Window(window) => {
                let req = &mut child_required[0];
                for item in &window.arguments {
                    item.scalar.collect_used_columns(req);
                    req.insert(item.index);
                }
                for item in &window.partition_by {
                    item.scalar.collect_used_columns(req);
                    req.insert(item.index);
                }
                for item in &window.order_by {
                    item.order_by_item.scalar.collect_used_columns(req);
                    req.insert(item.order_by_item.index);
                }
            }
            RelOperator::WindowGroup(window_group) => {
                let req = &mut child_required[0];
                for window in &window_group.windows {
                    req.remove(&window.index);
                }
                for item in &window_group.scalar_items {
                    item.scalar.collect_used_columns(req);
                    req.insert(item.index);
                }
                for window in &window_group.windows {
                    for item in &window.arguments {
                        item.scalar.collect_used_columns(req);
                        req.insert(item.index);
                    }
                    for item in &window.partition_by {
                        item.scalar.collect_used_columns(req);
                        req.insert(item.index);
                    }
                    for item in &window.order_by {
                        item.order_by_item.scalar.collect_used_columns(req);
                        req.insert(item.order_by_item.index);
                    }
                }
            }
            RelOperator::Sort(sort) => {
                let req = &mut child_required[0];
                for item in &sort.items {
                    req.insert(item.index);
                }
            }
            RelOperator::TopN(top_n) => {
                let req = &mut child_required[0];
                for item in &top_n.items {
                    req.insert(item.index);
                }
            }
            RelOperator::Join(join) => {
                let (left, right) = join.derive_children_required_columns(parent_required);
                child_required[0] = left;
                child_required[1] = right;
            }
            RelOperator::UnionAll(union_all) => {
                let (left_required, right_required) = if !union_all.cte_scan_names.is_empty() {
                    let left: ColumnSet = union_all
                        .left_outputs
                        .iter()
                        .map(|(index, _)| *index)
                        .collect();
                    let right: ColumnSet = union_all
                        .right_outputs
                        .iter()
                        .map(|(index, _)| *index)
                        .collect();
                    (left, right)
                } else {
                    let offset_indices: Vec<usize> = (0..union_all.left_outputs.len())
                        .filter(|index| parent_required.contains(&union_all.output_indexes[*index]))
                        .collect();

                    if offset_indices.is_empty() {
                        (
                            union_all
                                .left_outputs
                                .first()
                                .map(|(index, _)| ColumnSet::from([*index]))
                                .unwrap_or_default(),
                            union_all
                                .right_outputs
                                .first()
                                .map(|(index, _)| ColumnSet::from([*index]))
                                .unwrap_or_default(),
                        )
                    } else {
                        offset_indices.iter().fold(
                            (ColumnSet::default(), ColumnSet::default()),
                            |(mut left, mut right), &index| {
                                left.insert(union_all.left_outputs[index].0);
                                right.insert(union_all.right_outputs[index].0);
                                (left, right)
                            },
                        )
                    }
                };
                child_required[0] = left_required;
                child_required[1] = right_required;
            }
            RelOperator::ProjectSet(project_set) => {
                let req = &mut child_required[0];
                for item in &project_set.srfs {
                    item.scalar.collect_used_columns(req);
                }
            }
            RelOperator::Udf(udf) => {
                let req = &mut child_required[0];
                for item in &udf.items {
                    if parent_required.contains(&item.index) {
                        item.scalar.collect_used_columns(req);
                    }
                }
            }
            RelOperator::AsyncFunction(async_func) => {
                let req = &mut child_required[0];
                for item in &async_func.items {
                    if parent_required.contains(&item.index) {
                        item.scalar.collect_used_columns(req);
                    }
                }
            }
            RelOperator::Scan(_)
            | RelOperator::DummyTableScan(_)
            | RelOperator::ConstantTableScan(_)
            | RelOperator::CacheScan(_)
            | RelOperator::RecursiveCteScan(_)
            | RelOperator::CompactBlock(_)
            | RelOperator::MutationSource(_)
            | RelOperator::MaterializedCTERef(_)
            | RelOperator::Sequence(_)
            | RelOperator::MaterializedCTE(_)
            | RelOperator::Mutation(_)
            | RelOperator::ExpressionScan(_)
            | RelOperator::Limit(_) => {}
        }

        child_required
    }
}

impl_try_from_rel_operator! {
    Scan,
    Join,
    EvalScalar,
    Filter,
    Aggregate,
    Sort,
    Limit,
    TopN,
    UnionAll,
    DummyTableScan,
    Window,
    WindowGroup,
    ProjectSet,
    ConstantTableScan,
    ExpressionScan,
    CacheScan,
    Udf,
    RecursiveCteScan,
    AsyncFunction,
    Mutation,
    CompactBlock,
    MutationSource,
    MaterializedCTE,
    MaterializedCTERef,
    Sequence
}

/// Execution operators. Aggregate is deliberately a different payload type.
///
/// ```compile_fail
/// use databend_common_sql::optimizer::ir::PExpr;
/// use databend_common_sql::plans::RelOperator;
/// fn execute(logical: RelOperator) -> PExpr { PExpr::create_leaf(logical) }
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash, EnumAsInner)]
pub enum PhysicalRelOperator {
    Scan(Scan),
    Join(PhysicalJoin),
    EvalScalar(EvalScalar),
    Filter(Filter),
    Aggregate(PhysicalAggregate),
    Sort(Sort),
    Limit(Limit),
    TopN(TopN),
    Exchange(Exchange),
    UnionAll(UnionAll),
    DummyTableScan(DummyTableScan),
    Window(Window),
    WindowGroup(WindowGroup),
    ProjectSet(ProjectSet),
    ConstantTableScan(ConstantTableScan),
    ExpressionScan(ExpressionScan),
    CacheScan(CacheScan),
    Udf(Udf),
    RecursiveCteScan(RecursiveCteScan),
    AsyncFunction(AsyncFunction),
    Mutation(Mutation),
    CompactBlock(CompactBlock),
    MutationSource(MutationSource),
    MaterializedCTE(MaterializedCTE),
    MaterializedCTERef(MaterializedCTERef),
    Sequence(Sequence),
}

impl_try_from_rel_operator!(@enum PhysicalRelOperator, Scan, Scan);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, Join, PhysicalJoin);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, EvalScalar, EvalScalar);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, Filter, Filter);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, Aggregate, PhysicalAggregate);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, Sort, Sort);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, Limit, Limit);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, TopN, TopN);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, Exchange, Exchange);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, UnionAll, UnionAll);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, DummyTableScan, DummyTableScan);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, Window, Window);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, WindowGroup, WindowGroup);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, ProjectSet, ProjectSet);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, ConstantTableScan, ConstantTableScan);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, ExpressionScan, ExpressionScan);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, CacheScan, CacheScan);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, Udf, Udf);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, RecursiveCteScan, RecursiveCteScan);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, AsyncFunction, AsyncFunction);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, Mutation, Mutation);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, CompactBlock, CompactBlock);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, MutationSource, MutationSource);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, MaterializedCTE, MaterializedCTE);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, MaterializedCTERef, MaterializedCTERef);
impl_try_from_rel_operator!(@enum PhysicalRelOperator, Sequence, Sequence);
impl Operator for PhysicalRelOperator {
    fn rel_op(&self) -> RelOp {
        impl_match_rel_op!(@enum PhysicalRelOperator, self, rel_op, rel_op,)
    }

    fn arity(&self) -> usize {
        impl_match_rel_op!(@enum PhysicalRelOperator, self, rel_op, arity,)
    }

    fn scalar_expr_iter(&self) -> Box<dyn Iterator<Item = &ScalarExpr> + '_> {
        impl_match_rel_op!(@enum PhysicalRelOperator, self, rel_op, scalar_expr_iter,)
    }

    fn derive_relational_prop(&self, rel_expr: &RelExpr) -> Result<Arc<RelationalProperty>> {
        impl_match_rel_op!(@enum PhysicalRelOperator, self, rel_op, derive_relational_prop, rel_expr)
    }

    fn derive_stats(&self, rel_expr: &RelExpr, stat_ctx: &StatContext) -> Result<Arc<StatInfo>> {
        impl_match_rel_op!(@enum PhysicalRelOperator, self, rel_op, derive_stats, rel_expr, stat_ctx)
    }
}

impl PhysicalOperator for PhysicalRelOperator {
    fn derive_physical_prop(&self, rel_expr: &RelExpr) -> Result<PhysicalProperty> {
        impl_match_rel_op!(@enum PhysicalRelOperator, self, rel_op, derive_physical_prop, rel_expr)
    }
    fn compute_required_prop_child(
        &self,
        ctx: Arc<dyn TableContext>,
        rel_expr: &RelExpr,
        child_index: usize,
        required: &RequiredProperty,
    ) -> Result<RequiredProperty> {
        impl_match_rel_op!(@enum PhysicalRelOperator, self, rel_op, compute_required_prop_child, ctx, rel_expr, child_index, required)
    }
    fn compute_required_prop_children(
        &self,
        ctx: Arc<dyn TableContext>,
        rel_expr: &RelExpr,
        required: &RequiredProperty,
    ) -> Result<Vec<Vec<RequiredProperty>>> {
        impl_match_rel_op!(@enum PhysicalRelOperator, self, rel_op, compute_required_prop_children, ctx, rel_expr, required)
    }
}

impl PhysicalRelOperator {
    pub fn has_subquery(&self) -> bool {
        let mut iter = self.scalar_expr_iter();
        iter.any(|expr| expr.has_subquery())
    }

    pub fn support_lazy_materialize(&self) -> bool {
        !matches!(
            self,
            PhysicalRelOperator::CacheScan(_)
                | PhysicalRelOperator::UnionAll(_)
                | PhysicalRelOperator::DummyTableScan(_)
                | PhysicalRelOperator::ExpressionScan(_)
                | PhysicalRelOperator::ConstantTableScan(_)
        )
    }

    pub fn collect_subquery(&self) -> Vec<SubqueryExpr> {
        let mut subqueries = Vec::new();
        for scalar in self.scalar_expr_iter() {
            scalar.collect_subquery(&mut subqueries);
        }
        subqueries
    }

    /// Derive the required columns for each child of this physical operator given
    /// `parent_required`. Shared by physical plan column pruning and Cascades
    /// top-down required-column propagation for broadcast byte budgeting.
    pub fn derive_children_required_columns(
        &self,
        arity: usize,
        parent_required: &ColumnSet,
    ) -> Vec<ColumnSet> {
        if arity == 0 {
            return vec![];
        }

        let mut child_required: Vec<ColumnSet> =
            (0..arity).map(|_| parent_required.clone()).collect();

        match self {
            PhysicalRelOperator::EvalScalar(eval_scalar) => {
                let req = &mut child_required[0];
                for item in &eval_scalar.items {
                    if parent_required.contains(&item.index) {
                        item.scalar.collect_used_columns(req);
                    }
                }
            }
            PhysicalRelOperator::Filter(filter) => {
                let req = &mut child_required[0];
                for predicate in &filter.predicates {
                    predicate.collect_used_columns(req);
                }
            }
            PhysicalRelOperator::Aggregate(physical) => {
                let agg = &physical.aggregate;
                let req = &mut child_required[0];
                for item in &agg.group_items {
                    req.insert(item.index);
                    item.scalar.collect_used_columns(req);
                }
                for item in &agg.aggregate_functions {
                    if parent_required.contains(&item.index) {
                        item.scalar.collect_used_columns(req);
                    }
                }
            }
            PhysicalRelOperator::Window(window) => {
                let req = &mut child_required[0];
                for item in &window.arguments {
                    item.scalar.collect_used_columns(req);
                    req.insert(item.index);
                }
                for item in &window.partition_by {
                    item.scalar.collect_used_columns(req);
                    req.insert(item.index);
                }
                for item in &window.order_by {
                    item.order_by_item.scalar.collect_used_columns(req);
                    req.insert(item.order_by_item.index);
                }
            }
            PhysicalRelOperator::WindowGroup(window_group) => {
                let req = &mut child_required[0];
                for window in &window_group.windows {
                    req.remove(&window.index);
                }
                for item in &window_group.scalar_items {
                    item.scalar.collect_used_columns(req);
                    req.insert(item.index);
                }
                for window in &window_group.windows {
                    for item in &window.arguments {
                        item.scalar.collect_used_columns(req);
                        req.insert(item.index);
                    }
                    for item in &window.partition_by {
                        item.scalar.collect_used_columns(req);
                        req.insert(item.index);
                    }
                    for item in &window.order_by {
                        item.order_by_item.scalar.collect_used_columns(req);
                        req.insert(item.order_by_item.index);
                    }
                }
            }
            PhysicalRelOperator::Sort(sort) => {
                let req = &mut child_required[0];
                for item in &sort.items {
                    req.insert(item.index);
                }
            }
            PhysicalRelOperator::TopN(top_n) => {
                let req = &mut child_required[0];
                for item in &top_n.items {
                    req.insert(item.index);
                }
            }
            PhysicalRelOperator::Join(join) => {
                let (left, right) = join.derive_children_required_columns(parent_required);
                child_required[0] = left;
                child_required[1] = right;
            }
            PhysicalRelOperator::UnionAll(union_all) => {
                let (left_required, right_required) = if !union_all.cte_scan_names.is_empty() {
                    let left: ColumnSet = union_all
                        .left_outputs
                        .iter()
                        .map(|(index, _)| *index)
                        .collect();
                    let right: ColumnSet = union_all
                        .right_outputs
                        .iter()
                        .map(|(index, _)| *index)
                        .collect();

                    (left, right)
                } else {
                    let offset_indices: Vec<usize> = (0..union_all.left_outputs.len())
                        .filter(|index| parent_required.contains(&union_all.output_indexes[*index]))
                        .collect();

                    if offset_indices.is_empty() {
                        (
                            union_all
                                .left_outputs
                                .first()
                                .map(|(index, _)| ColumnSet::from([*index]))
                                .unwrap_or_default(),
                            union_all
                                .right_outputs
                                .first()
                                .map(|(index, _)| ColumnSet::from([*index]))
                                .unwrap_or_default(),
                        )
                    } else {
                        offset_indices.iter().fold(
                            (ColumnSet::default(), ColumnSet::default()),
                            |(mut left, mut right), &index| {
                                left.insert(union_all.left_outputs[index].0);
                                right.insert(union_all.right_outputs[index].0);
                                (left, right)
                            },
                        )
                    }
                };
                child_required[0] = left_required;
                child_required[1] = right_required;
            }
            PhysicalRelOperator::Exchange(
                Exchange::NodeToNodeHash(exprs) | Exchange::GlobalHash(exprs),
            ) => {
                let req = &mut child_required[0];
                for expr in exprs {
                    expr.collect_used_columns(req);
                }
            }
            PhysicalRelOperator::ProjectSet(project_set) => {
                let req = &mut child_required[0];
                for item in &project_set.srfs {
                    item.scalar.collect_used_columns(req);
                }
            }
            PhysicalRelOperator::Udf(udf) => {
                let req = &mut child_required[0];
                for item in &udf.items {
                    if parent_required.contains(&item.index) {
                        item.scalar.collect_used_columns(req);
                    }
                }
            }
            PhysicalRelOperator::AsyncFunction(async_func) => {
                let req = &mut child_required[0];
                for item in &async_func.items {
                    if parent_required.contains(&item.index) {
                        item.scalar.collect_used_columns(req);
                    }
                }
            }
            PhysicalRelOperator::Scan(_)
            | PhysicalRelOperator::DummyTableScan(_)
            | PhysicalRelOperator::ConstantTableScan(_)
            | PhysicalRelOperator::CacheScan(_)
            | PhysicalRelOperator::RecursiveCteScan(_)
            | PhysicalRelOperator::CompactBlock(_)
            | PhysicalRelOperator::MutationSource(_)
            | PhysicalRelOperator::MaterializedCTERef(_)
            | PhysicalRelOperator::Sequence(_)
            | PhysicalRelOperator::MaterializedCTE(_)
            | PhysicalRelOperator::Mutation(_)
            | PhysicalRelOperator::ExpressionScan(_)
            | PhysicalRelOperator::Limit(_)
            | PhysicalRelOperator::Exchange(_) => {}
        }

        child_required
    }
}

/// Memo identities preserve the phase, including when payloads happen to be shared.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum MemoOperator {
    Logical(Arc<RelOperator>),
    Physical(Arc<PhysicalRelOperator>),
}

impl Share for MemoOperator {}

impl MemoOperator {
    pub fn logical(&self) -> Option<&Arc<RelOperator>> {
        match self {
            Self::Logical(op) => Some(op),
            Self::Physical(_) => None,
        }
    }
    pub fn physical(&self) -> Option<&Arc<PhysicalRelOperator>> {
        match self {
            Self::Physical(op) => Some(op),
            Self::Logical(_) => None,
        }
    }
    pub fn is_logical(&self) -> bool {
        self.logical().is_some()
    }
    pub fn is_physical(&self) -> bool {
        self.physical().is_some()
    }
}

impl Operator for MemoOperator {
    fn rel_op(&self) -> RelOp {
        match self {
            Self::Logical(op) => op.rel_op(),
            Self::Physical(op) => op.rel_op(),
        }
    }
    fn scalar_expr_iter(&self) -> Box<dyn Iterator<Item = &ScalarExpr> + '_> {
        match self {
            Self::Logical(op) => op.scalar_expr_iter(),
            Self::Physical(op) => op.scalar_expr_iter(),
        }
    }
    fn arity(&self) -> usize {
        match self {
            Self::Logical(op) => op.arity(),
            Self::Physical(op) => op.arity(),
        }
    }
    fn derive_relational_prop(&self, rel: &RelExpr) -> Result<Arc<RelationalProperty>> {
        match self {
            Self::Logical(op) => op.derive_relational_prop(rel),
            Self::Physical(op) => op.derive_relational_prop(rel),
        }
    }
    fn derive_stats(&self, rel: &RelExpr, ctx: &StatContext) -> Result<Arc<StatInfo>> {
        match self {
            Self::Logical(op) => op.derive_stats(rel, ctx),
            Self::Physical(op) => op.derive_stats(rel, ctx),
        }
    }
}
impl PhysicalOperator for MemoOperator {
    fn derive_physical_prop(&self, rel: &RelExpr) -> Result<PhysicalProperty> {
        self.physical()
            .ok_or_else(|| {
                ErrorCode::Internal(
                    "Cannot derive execution properties of a logical Memo candidate",
                )
            })?
            .derive_physical_prop(rel)
    }
    fn compute_required_prop_child(
        &self,
        ctx: Arc<dyn TableContext>,
        rel: &RelExpr,
        index: usize,
        required: &RequiredProperty,
    ) -> Result<RequiredProperty> {
        self.physical()
            .ok_or_else(|| {
                ErrorCode::Internal(
                    "Cannot require execution properties of a logical Memo candidate",
                )
            })?
            .compute_required_prop_child(ctx, rel, index, required)
    }
    fn compute_required_prop_children(
        &self,
        ctx: Arc<dyn TableContext>,
        rel: &RelExpr,
        required: &RequiredProperty,
    ) -> Result<Vec<Vec<RequiredProperty>>> {
        self.physical()
            .ok_or_else(|| {
                ErrorCode::Internal(
                    "Cannot require execution properties of a logical Memo candidate",
                )
            })?
            .compute_required_prop_children(ctx, rel, required)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::Symbol;
    use crate::Visibility;
    use crate::optimizer::ir::SExpr;
    use crate::plans::BoundColumnRef;
    use crate::plans::ScalarItem;
    use crate::plans::Scan;
    use crate::plans::SortItem;
    use crate::plans::WindowFuncType;
    use crate::plans::WindowPartition;

    fn column(index: usize) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                format!("c{index}"),
                Symbol::new(index),
                Box::new(DataType::Number(NumberDataType::Int32)),
                Visibility::Visible,
            )
            .build(),
        })
    }

    fn column_set(indices: &[usize]) -> ColumnSet {
        indices.iter().copied().map(Symbol::new).collect()
    }

    fn scan(columns: &[usize]) -> SExpr {
        SExpr::create_leaf(Scan {
            columns: column_set(columns),
            ..Default::default()
        })
    }

    fn assert_outer_columns(name: &str, s_expr: &SExpr) -> Result<()> {
        let property = RelExpr::with_s_expr(s_expr).derive_relational_prop()?;
        assert_eq!(property.outer_columns, column_set(&[0]), "{name}");
        Ok(())
    }

    #[test]
    fn test_relational_properties_track_scalar_outer_columns() -> Result<()> {
        let aggregate = Aggregate {
            group_items: vec![ScalarItem {
                scalar: column(0),
                index: Symbol::new(2),
            }],
            ..Default::default()
        };
        assert_outer_columns("aggregate", &SExpr::create_unary(aggregate, scan(&[1])))?;

        let window = Window {
            span: None,
            index: Symbol::new(2),
            function: WindowFuncType::RowNumber,
            arguments: vec![],
            partition_by: vec![ScalarItem {
                scalar: column(0),
                index: Symbol::new(3),
            }],
            order_by: vec![],
            frame: Default::default(),
            limit: None,
            top: None,
        };
        assert_outer_columns("window", &SExpr::create_unary(window, scan(&[1])))?;

        let union = UnionAll {
            left_outputs: vec![(Symbol::new(2), Some(column(0)))],
            right_outputs: vec![(Symbol::new(2), None)],
            cte_scan_names: vec![],
            logical_recursive_cte_id: None,
            output_indexes: vec![Symbol::new(2)],
        };
        assert_outer_columns(
            "union",
            &SExpr::create_binary(union, scan(&[1]), scan(&[1])),
        )?;

        let sort = Sort {
            items: vec![],
            limit: None,
            after_exchange: None,
            pre_projection: None,
            window_partition: Some(WindowPartition {
                partition_by: vec![ScalarItem {
                    scalar: column(0),
                    index: Symbol::new(3),
                }],
                top: None,
                func: WindowFuncType::RowNumber,
            }),
        };
        assert_outer_columns("sort", &SExpr::create_unary(sort, scan(&[1, 3])))?;

        let top_n = TopN {
            items: vec![SortItem {
                index: Symbol::new(0),
                asc: true,
                nulls_first: false,
            }],
            limit: 1,
            offset: 0,
            lazy_columns: ColumnSet::new(),
            after_exchange: None,
        };
        assert_outer_columns("top_n", &SExpr::create_unary(top_n, scan(&[1])))?;

        Ok(())
    }
}
