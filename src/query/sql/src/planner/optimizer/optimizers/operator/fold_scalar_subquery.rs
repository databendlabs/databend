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

use async_recursion::async_recursion;
use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::table::DistributionLevel;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionKind;
use databend_common_expression::Scalar;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::ColumnSet;
use crate::MetadataRef;
use crate::Symbol;
use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::PhysicalPlanner;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::recursive::RecursiveRuleOptimizer;
use crate::optimizer::optimizers::rule::DEFAULT_REWRITE_RULES;
use crate::optimizer::optimizers::rule::is_falsy;
use crate::plans::ConstantExpr;
use crate::plans::DummyTableScan;
use crate::plans::EvalScalar;
use crate::plans::Join;
use crate::plans::JoinType;
use crate::plans::Limit;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;

/// Largest folded value kept as a plan constant.
const MAX_FOLDED_SCALAR_BYTES: usize = 64 * 1024;

/// Fold small, deterministic, read-only uncorrelated scalar subqueries (the right child of
/// unconditional `LeftSingle` joins produced by `SubqueryDecorrelatorOptimizer`) into
/// `EvalScalar(TypedConstantExpr) -> DummyTableScan::with_source_tables(...)`.
///
/// Downstream `RuleEliminateConstantJoin` then removes the join and exposes the folded constant
/// to standard filter pushdown, partition pruning, and Prewhere.
pub struct FoldScalarSubqueryOptimizer {
    opt_ctx: Arc<OptimizerContext>,
    folded_count: usize,
}

impl FoldScalarSubqueryOptimizer {
    pub fn new(opt_ctx: Arc<OptimizerContext>) -> Self {
        Self {
            opt_ctx,
            folded_count: 0,
        }
    }

    #[async_recursion]
    async fn fold_expr(&mut self, s_expr: SExpr, required: &ColumnSet) -> Result<SExpr> {
        if let RelOperator::Filter(filter) = s_expr.plan()
            && filter.predicates.iter().any(is_falsy)
        {
            return Ok(s_expr);
        }

        if s_expr.arity() == 0 {
            return Ok(s_expr);
        }

        let child_required = s_expr
            .plan()
            .derive_children_required_columns(s_expr.arity(), required);

        if let RelOperator::Join(join) = s_expr.plan()
            && is_unconditional_left_single(join)
        {
            let left = self
                .fold_expr(s_expr.left_child().clone(), &child_required[0])
                .await?;

            let right_orig = s_expr.right_child().clone();
            let right_prop = right_orig.derive_relational_prop()?;
            let right_used: ColumnSet = right_prop
                .output_columns
                .intersection(&child_required[1])
                .copied()
                .collect();

            let right = if right_used.len() == 1 {
                let sym = *right_used.iter().next().unwrap();
                let right_folded = self.fold_expr(right_orig, &ColumnSet::from([sym])).await?;
                match self.try_fold_scalar_subquery(&right_folded, sym).await? {
                    Some(folded) => {
                        self.folded_count += 1;
                        folded
                    }
                    None => right_folded,
                }
            } else {
                self.fold_expr(right_orig, &child_required[1]).await?
            };

            return Ok(s_expr.replace_children([Arc::new(left), Arc::new(right)]));
        }

        let mut new_children = Vec::with_capacity(s_expr.arity());
        for (idx, child) in s_expr.children().enumerate() {
            let folded = self.fold_expr(child.clone(), &child_required[idx]).await?;
            new_children.push(Arc::new(folded));
        }
        Ok(s_expr.replace_children(new_children))
    }

    async fn try_fold_scalar_subquery(&self, right: &SExpr, sym: Symbol) -> Result<Option<SExpr>> {
        if is_constant_dummy_scan(right) {
            return Ok(None);
        }

        let metadata = self.opt_ctx.get_metadata();
        if !is_foldable_subquery(right, &metadata) {
            return Ok(None);
        }

        let source_tables = DummyTableScan::collect_source_tables(right);
        if source_tables.is_empty() {
            return Ok(None);
        }

        let Some(executor) = self.opt_ctx.get_sample_executor() else {
            return Ok(None);
        };

        let table_ctx = self.opt_ctx.get_table_ctx();
        let sub_opt_ctx = OptimizerContext::new(
            table_ctx.clone(),
            metadata.clone(),
            self.opt_ctx.get_function_context().clone(),
        )
        .with_settings(&table_ctx.get_settings())?;
        sub_opt_ctx.set_force_local_execution();
        sub_opt_ctx.set_output_columns(Some(ColumnSet::from([sym])));

        let mut rule_opt = RecursiveRuleOptimizer::new(sub_opt_ctx.clone(), &DEFAULT_REWRITE_RULES);
        let Ok(rewritten) = rule_opt.optimize(right.clone()).await else {
            return Ok(None);
        };

        if is_constant_dummy_scan(&rewritten) {
            return Ok(None);
        }

        let limited = rewritten.build_unary(Limit {
            before_exchange: false,
            limit: Some(2),
            offset: 0,
            lazy_columns: ColumnSet::new(),
        });

        let Ok(planned) = PhysicalPlanner::new(sub_opt_ctx).plan_local(limited).await else {
            return Ok(None);
        };

        let blocks = match executor
            .execute_planned_query(planned, metadata.clone(), &[sym])
            .await
        {
            Ok(Some(blocks)) => blocks,
            Ok(None) => return Ok(None),
            // A failed attempt falls back to the join, unless the statement was aborted or ran out
            // of time, which must not be retried with a fresh budget.
            Err(err) => {
                if err.code() == ErrorCode::QUERY_TIMEOUT || table_ctx.check_aborting().is_err() {
                    return Err(err);
                }
                return Ok(None);
            }
        };
        let Some(value) = extract_single_scalar(&blocks) else {
            return Ok(None);
        };
        if value.as_ref().memory_size() > MAX_FOLDED_SCALAR_BYTES {
            return Ok(None);
        }

        let target_type = metadata.read().column(sym).data_type().wrap_nullable();
        metadata.write().add_folded_source_tables(&source_tables);
        let folded = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: ScalarExpr::TypedConstantExpr(
                            ConstantExpr { span: None, value },
                            target_type,
                        ),
                        index: sym,
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(Arc::new(
                DummyTableScan::with_source_tables(source_tables).into(),
            ))),
        );

        Ok(Some(folded))
    }
}

#[async_trait::async_trait]
impl Optimizer for FoldScalarSubqueryOptimizer {
    fn name(&self) -> String {
        "FoldScalarSubqueryOptimizer".to_string()
    }

    async fn optimize(&mut self, s_expr: SExpr) -> Result<SExpr> {
        if self.opt_ctx.get_sample_executor().is_none() || !has_unconditional_left_single(&s_expr) {
            return Ok(s_expr);
        }

        let root_required = match self.opt_ctx.get_output_columns() {
            Some(cols) => cols,
            None => s_expr.derive_relational_prop()?.output_columns.clone(),
        };
        self.fold_expr(s_expr, &root_required).await
    }

    fn stats(&self) -> Option<String> {
        (self.folded_count > 0).then(|| format!("folded={}", self.folded_count))
    }
}

fn is_unconditional_left_single(join: &Join) -> bool {
    join.join_type == JoinType::LeftSingle
        && join.equi_conditions.is_empty()
        && join.non_equi_conditions.is_empty()
        && !join.from_correlated_subquery
        && !join.is_lateral
        && join.build_side_cache_info.is_none()
        && join.spatial_join.is_none()
        && join.runtime_filters.is_empty()
}

#[recursive::recursive]
fn has_unconditional_left_single(s_expr: &SExpr) -> bool {
    if let RelOperator::Join(join) = s_expr.plan()
        && is_unconditional_left_single(join)
    {
        return true;
    }
    s_expr.children().any(has_unconditional_left_single)
}

fn is_constant_dummy_scan(s_expr: &SExpr) -> bool {
    let mut cur = s_expr;
    while let RelOperator::EvalScalar(eval) = cur.plan() {
        if eval
            .items
            .iter()
            .any(|item| !scalar_is_foldable(&item.scalar))
        {
            return false;
        }
        let Ok(child) = cur.child(0) else {
            return false;
        };
        cur = child;
    }
    matches!(cur.plan(), RelOperator::DummyTableScan(_))
}

#[recursive::recursive]
fn is_foldable_subquery(s_expr: &SExpr, metadata: &MetadataRef) -> bool {
    let ok = match s_expr.plan() {
        RelOperator::Scan(scan) => {
            if scan.sample.is_some() || scan.update_stream_columns {
                return false;
            }
            let meta = metadata.read();
            let Some(entry) = meta.tables().get(scan.table_index) else {
                return false;
            };
            let table = entry.table();
            if !table.engine().eq_ignore_ascii_case("FUSE")
                || table.table_args().is_some()
                || table.is_stream()
                || table.is_stage_table()
                || matches!(table.distribution_level(), DistributionLevel::Warehouse)
                || !matches!(table.get_data_source_info(), DataSourceInfo::TableSource(_))
            {
                return false;
            }
            debug_assert!(scan.push_down_predicates.is_none() && scan.prewhere.is_none());
            scan.secure_predicates
                .iter()
                .flatten()
                .all(scalar_is_foldable)
        }
        RelOperator::DummyTableScan(_)
        | RelOperator::Sort(_)
        | RelOperator::TopN(_)
        | RelOperator::Limit(_) => true,
        RelOperator::Filter(filter) => filter.predicates.iter().all(scalar_is_foldable),
        RelOperator::EvalScalar(eval) => eval
            .items
            .iter()
            .all(|item| scalar_is_foldable(&item.scalar)),
        RelOperator::Aggregate(agg) => agg
            .group_items
            .iter()
            .chain(agg.aggregate_functions.iter())
            .all(|item| scalar_is_foldable(&item.scalar)),
        // Allow only already-folded nested uncorrelated scalar joins (eliminated by
        // RuleEliminateConstantJoin in the subquery rewrite pass); reject real multi-table joins.
        RelOperator::Join(join) => {
            is_unconditional_left_single(join) && is_constant_dummy_scan(s_expr.right_child())
        }
        _ => false,
    };

    ok && s_expr
        .children()
        .all(|child| is_foldable_subquery(child, metadata))
}

#[recursive::recursive]
fn scalar_is_foldable(expr: &ScalarExpr) -> bool {
    if expr.contains_nextval() {
        return false;
    }
    match expr {
        ScalarExpr::BoundColumnRef(_)
        | ScalarExpr::ConstantExpr(_)
        | ScalarExpr::TypedConstantExpr(_, _) => true,
        ScalarExpr::FunctionCall(func) => {
            if let Some(property) = BUILTIN_FUNCTIONS.get_property(&func.func_name)
                && (property.kind == FunctionKind::SRF || !property.is_deterministic())
            {
                return false;
            }
            func.arguments.iter().all(scalar_is_foldable)
        }
        ScalarExpr::CastExpr(cast) => scalar_is_foldable(&cast.argument),
        ScalarExpr::AggregateFunction(agg) => {
            agg.args.iter().all(scalar_is_foldable)
                && agg.sort_descs.iter().all(|s| scalar_is_foldable(&s.expr))
        }
        _ => false,
    }
}

/// The value of a `Limit(2)` scalar subquery: NULL for no rows, the value for one row, and
/// `None` for more rows, which keeps the cardinality error at execution.
fn extract_single_scalar(blocks: &[DataBlock]) -> Option<Scalar> {
    let mut rows = blocks.iter().filter(|block| block.num_rows() > 0);
    let Some(block) = rows.next() else {
        return Some(Scalar::Null);
    };
    if block.num_rows() > 1 || rows.next().is_some() {
        return None;
    }
    block
        .get_by_offset(0)
        .index(0)
        .map(|scalar| scalar.to_owned())
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_catalog::table::Table;
    use databend_common_catalog::table_context::TableContextSettings;
    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchemaRefExt;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::number::NumberColumn;
    use databend_common_meta_app::schema::TableInfo;
    use databend_common_meta_app::schema::TableMeta;
    use databend_common_sql_test_support::LiteTableContext;

    use super::*;
    use crate::Metadata;
    use crate::optimizer::ir::PlannedQuery;
    use crate::planner::QueryExecutor;
    use crate::plans::Scan;

    struct DummyFuseTable {
        info: TableInfo,
    }

    impl Table for DummyFuseTable {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn get_table_info(&self) -> &TableInfo {
            &self.info
        }
    }

    struct MockScalarExecutor {
        calls: AtomicUsize,
        result: Result<Option<Vec<DataBlock>>>,
    }

    #[async_trait::async_trait]
    impl QueryExecutor for MockScalarExecutor {
        async fn execute_query_with_sql_string(&self, _sql: &str) -> Result<Vec<DataBlock>> {
            unreachable!()
        }

        async fn execute_planned_query(
            &self,
            _planned: PlannedQuery,
            _metadata: MetadataRef,
            _output_columns: &[Symbol],
        ) -> Result<Option<Vec<DataBlock>>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.result.clone()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_fold_scalar_subquery_failures() -> Result<()> {
        let ctx = LiteTableContext::create().await?;
        let metadata = Metadata::default_ref();
        let make_scan = |col_name: &str| {
            let schema = TableSchemaRefExt::create(vec![TableField::new(
                col_name,
                TableDataType::Number(NumberDataType::Int64),
            )]);
            let info = TableInfo {
                meta: TableMeta {
                    engine: "FUSE".to_string(),
                    schema,
                    ..TableMeta::default()
                },
                ..TableInfo::default()
            };
            let table_idx = metadata.write().add_table(
                "default".to_string(),
                "default".to_string(),
                Arc::new(DummyFuseTable { info }),
                None,
                false,
                false,
                None,
            );
            let sym = metadata.write().add_base_table_column(
                col_name.to_string(),
                TableDataType::Number(NumberDataType::Int64),
                table_idx,
                None,
                0,
                Some(0),
                None,
            );
            let scan = SExpr::create_leaf(Arc::new(
                Scan {
                    table_index: table_idx,
                    columns: ColumnSet::from([sym]),
                    ..Scan::default()
                }
                .into(),
            ));
            (scan, sym)
        };

        let (left, left_sym) = make_scan("l");
        let (right, right_sym) = make_scan("r");
        let single_join = SExpr::create_binary(
            Arc::new(
                Join {
                    join_type: JoinType::LeftSingle,
                    ..Join::default()
                }
                .into(),
            ),
            Arc::new(left),
            Arc::new(right),
        );

        // A declined execution leaves the join untouched and records no folded source tables.
        let skip_mock = Arc::new(MockScalarExecutor {
            calls: AtomicUsize::new(0),
            result: Ok(None),
        });
        let opt_ctx =
            OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
                .set_sample_executor(Some(skip_mock.clone()))
                .clone();
        opt_ctx.set_output_columns(Some(ColumnSet::from([left_sym, right_sym])));
        let unchanged = FoldScalarSubqueryOptimizer::new(opt_ctx)
            .optimize(single_join.clone())
            .await?;
        assert_eq!(skip_mock.calls.load(Ordering::SeqCst), 1);
        assert!(!is_constant_dummy_scan(unchanged.right_child()));
        assert!(metadata.read().folded_source_table_indexes().is_empty());

        // A failed execution of a statement that is not aborted does not fail planning.
        let err_mock = Arc::new(MockScalarExecutor {
            calls: AtomicUsize::new(0),
            result: Err(ErrorCode::PermissionDenied("denied")),
        });
        let opt_ctx =
            OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
                .set_sample_executor(Some(err_mock.clone()))
                .clone();
        opt_ctx.set_output_columns(Some(ColumnSet::from([left_sym, right_sym])));
        let unchanged = FoldScalarSubqueryOptimizer::new(opt_ctx)
            .optimize(single_join.clone())
            .await?;
        assert_eq!(err_mock.calls.load(Ordering::SeqCst), 1);
        assert!(!is_constant_dummy_scan(unchanged.right_child()));

        // A timed-out execution fails the statement instead of retrying it as a join.
        let timeout_mock = Arc::new(MockScalarExecutor {
            calls: AtomicUsize::new(0),
            result: Err(ErrorCode::QueryTimeout("timeout")),
        });
        let opt_ctx =
            OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
                .set_sample_executor(Some(timeout_mock.clone()))
                .clone();
        opt_ctx.set_output_columns(Some(ColumnSet::from([left_sym, right_sym])));
        let err = FoldScalarSubqueryOptimizer::new(opt_ctx)
            .optimize(single_join)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::QUERY_TIMEOUT);

        Ok(())
    }

    fn i64_block(values: &[i64]) -> DataBlock {
        let col = Column::Number(NumberColumn::Int64(values.to_vec().into()));
        DataBlock::new(vec![BlockEntry::Column(col)], values.len())
    }

    #[test]
    fn test_extract_single_scalar() {
        assert_eq!(extract_single_scalar(&[]), Some(Scalar::Null));
        assert_eq!(extract_single_scalar(&[i64_block(&[])]), Some(Scalar::Null));
        assert_eq!(
            extract_single_scalar(&[i64_block(&[]), i64_block(&[42])]),
            Some(Scalar::Number(NumberScalar::Int64(42)))
        );
        assert_eq!(extract_single_scalar(&[i64_block(&[1, 2])]), None);
        assert_eq!(
            extract_single_scalar(&[i64_block(&[1]), i64_block(&[2])]),
            None
        );
    }
}
