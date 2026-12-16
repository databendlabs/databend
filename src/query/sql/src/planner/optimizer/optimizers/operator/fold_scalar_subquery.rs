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
use std::sync::Arc;

use async_recursion::async_recursion;
use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::table::DistributionLevel;
use databend_common_exception::Result;
use databend_common_expression::FunctionKind;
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

/// Fold small, deterministic, read-only uncorrelated scalar subqueries (the right child of
/// unconditional `LeftSingle` joins produced by `SubqueryDecorrelatorOptimizer`) into
/// `EvalScalar(TypedConstantExpr) -> DummyTableScan::with_source_tables(...)`.
///
/// Downstream `RuleEliminateConstantJoin` then removes the join and exposes the folded constant
/// to standard filter pushdown, partition pruning, and Prewhere.
pub struct FoldScalarSubqueryOptimizer {
    opt_ctx: Arc<OptimizerContext>,
    memo: HashMap<(SExpr, Symbol), Option<SExpr>>,
    folded_count: usize,
}

impl FoldScalarSubqueryOptimizer {
    pub fn new(opt_ctx: Arc<OptimizerContext>) -> Self {
        Self {
            opt_ctx,
            memo: HashMap::new(),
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
                self.try_fold_scalar_subquery(right_folded, sym).await?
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

    async fn try_fold_scalar_subquery(&mut self, right: SExpr, sym: Symbol) -> Result<SExpr> {
        if is_constant_dummy_scan(&right) {
            return Ok(right);
        }

        let key = (right.clone(), sym);
        if let Some(cached) = self.memo.get(&key) {
            return Ok(cached.clone().unwrap_or(right));
        }

        let metadata = self.opt_ctx.get_metadata();
        if !is_foldable_subquery(&right, &metadata) {
            self.memo.insert(key, None);
            return Ok(right);
        }

        let Some(executor) = self.opt_ctx.get_sample_executor() else {
            return Ok(right);
        };

        let source_tables = DummyTableScan::collect_source_tables(&right);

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
        let rewritten = match rule_opt.optimize(right.clone()).await {
            Ok(expr) => expr,
            Err(_) => {
                self.memo.insert(key, None);
                return Ok(right);
            }
        };

        if is_constant_dummy_scan(&rewritten) {
            {
                let mut meta = metadata.write();
                meta.mark_folded_scalar_subquery();
                meta.add_folded_source_tables(&source_tables);
            }
            self.folded_count += 1;
            self.memo.insert(key, Some(rewritten.clone()));
            return Ok(rewritten);
        }

        let limited = rewritten.build_unary(Limit {
            before_exchange: false,
            limit: Some(2),
            offset: 0,
            lazy_columns: ColumnSet::new(),
        });

        let planned = match PhysicalPlanner::new(sub_opt_ctx).plan_local(limited).await {
            Ok(planned) => planned,
            Err(_) => {
                self.memo.insert(key, None);
                return Ok(right);
            }
        };

        let Some(value) = executor
            .execute_scalar_subquery(planned, metadata.clone(), sym, &source_tables)
            .await?
        else {
            self.memo.insert(key, None);
            return Ok(right);
        };

        let target_type = metadata.read().column(sym).data_type().wrap_nullable();
        {
            let mut meta = metadata.write();
            meta.mark_folded_scalar_subquery();
            meta.add_folded_source_tables(&source_tables);
        }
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

        self.folded_count += 1;
        self.memo.insert(key, Some(folded.clone()));
        Ok(folded)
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
            scan.push_down_predicates
                .iter()
                .flatten()
                .chain(scan.secure_predicates.iter().flatten())
                .chain(scan.prewhere.iter().flat_map(|p| p.predicates.iter()))
                .all(scalar_is_foldable)
        }
        RelOperator::DummyTableScan(_)
        | RelOperator::ConstantTableScan(_)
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
                && (property.kind == FunctionKind::SRF || property.non_deterministic)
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

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_catalog::table::Table;
    use databend_common_catalog::table_args::TableArgs;
    use databend_common_catalog::table_context::TableContextSettings;
    use databend_common_exception::ErrorCode;
    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchemaRefExt;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::DataType;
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
    use crate::plans::ConstantTableScan;
    use crate::plans::Filter;
    use crate::plans::FunctionCall;
    use crate::plans::JoinEquiCondition;
    use crate::plans::Scan;

    struct DummyTestTable {
        info: TableInfo,
        dist: DistributionLevel,
        has_args: bool,
    }

    impl Table for DummyTestTable {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn get_table_info(&self) -> &TableInfo {
            &self.info
        }

        fn distribution_level(&self) -> DistributionLevel {
            match self.dist {
                DistributionLevel::Local => DistributionLevel::Local,
                DistributionLevel::Cluster => DistributionLevel::Cluster,
                DistributionLevel::Warehouse => DistributionLevel::Warehouse,
            }
        }

        fn table_args(&self) -> Option<TableArgs> {
            self.has_args
                .then(|| TableArgs::new_positioned(vec![Scalar::String("arg".to_string())]))
        }
    }

    struct MockScalarExecutor {
        calls: AtomicUsize,
        result: Result<Option<Scalar>>,
    }

    #[async_trait::async_trait]
    impl QueryExecutor for MockScalarExecutor {
        async fn execute_query_with_sql_string(&self, _sql: &str) -> Result<Vec<DataBlock>> {
            unreachable!()
        }

        async fn execute_scalar_subquery(
            &self,
            _planned: PlannedQuery,
            _metadata: MetadataRef,
            _output_column: Symbol,
            _source_tables: &[crate::IndexType],
        ) -> Result<Option<Scalar>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.result.clone()
        }
    }

    #[test]
    fn test_scalar_is_foldable_and_helpers() -> Result<()> {
        let lit = ScalarExpr::ConstantExpr(ConstantExpr {
            span: None,
            value: Scalar::Number(NumberScalar::Int64(1)),
        });
        assert!(scalar_is_foldable(&lit));

        let plus: ScalarExpr =
            FunctionCall::new(None, "plus", vec![], vec![lit.clone(), lit.clone()])?.into();
        assert!(scalar_is_foldable(&plus));

        let rand_call: ScalarExpr = FunctionCall::new(None, "rand", vec![], vec![])?.into();
        assert!(!scalar_is_foldable(&rand_call));

        let agg = ScalarExpr::AggregateFunction(crate::plans::AggregateFunction {
            span: None,
            func_name: "max".to_string(),
            distinct: false,
            params: vec![],
            args: vec![lit.clone()],
            return_type: Box::new(DataType::Number(NumberDataType::Int64).wrap_nullable()),
            sort_descs: vec![],
            display_name: "max(1)".to_string(),
        });
        assert!(scalar_is_foldable(&agg));

        let base_join = Join {
            join_type: JoinType::LeftSingle,
            ..Join::default()
        };
        assert!(is_unconditional_left_single(&base_join));
        assert!(!is_unconditional_left_single(&Join {
            from_correlated_subquery: true,
            ..base_join.clone()
        }));
        assert!(!is_unconditional_left_single(&Join {
            is_lateral: true,
            ..base_join.clone()
        }));
        assert!(!is_unconditional_left_single(&Join {
            equi_conditions: vec![JoinEquiCondition {
                left: lit.clone(),
                right: lit.clone(),
                is_null_equal: false,
            }],
            ..base_join
        }));

        let nested_dummy = SExpr::create_unary(
            Arc::new(
                EvalScalar {
                    items: vec![ScalarItem {
                        scalar: lit,
                        index: Symbol::new(0),
                    }],
                }
                .into(),
            ),
            Arc::new(SExpr::create_leaf(Arc::new(
                DummyTableScan::with_source_tables(vec![3, 1]).into(),
            ))),
        );
        assert!(is_constant_dummy_scan(&nested_dummy));
        assert_eq!(DummyTableScan::collect_source_tables(&nested_dummy), vec![
            1, 3
        ]);

        // Reject warehouse-broadcast tables (e.g. system.processes) and side-effecting table functions.
        let metadata = Metadata::default_ref();
        let make_scan = |engine: &str, dist: DistributionLevel, has_args: bool| {
            let info = TableInfo {
                meta: TableMeta {
                    engine: engine.to_string(),
                    ..TableMeta::default()
                },
                ..TableInfo::default()
            };
            let idx = metadata.write().add_table(
                "default".to_string(),
                "default".to_string(),
                Arc::new(DummyTestTable {
                    info,
                    dist,
                    has_args,
                }),
                None,
                false,
                false,
                None,
            );
            SExpr::create_leaf(Arc::new(
                Scan {
                    table_index: idx,
                    ..Scan::default()
                }
                .into(),
            ))
        };
        assert!(is_foldable_subquery(
            &make_scan("FUSE", DistributionLevel::Cluster, false),
            &metadata
        ));
        assert!(!is_foldable_subquery(
            &make_scan("SystemNumbers", DistributionLevel::Cluster, true),
            &metadata
        ));
        assert!(!is_foldable_subquery(
            &make_scan("SystemProcesses", DistributionLevel::Warehouse, false),
            &metadata
        ));
        assert!(!is_foldable_subquery(
            &make_scan("SendNotification", DistributionLevel::Local, true),
            &metadata
        ));
        Ok(())
    }

    fn const_scan(sym: Symbol, values: &[i64]) -> SExpr {
        let ty = DataType::Number(NumberDataType::Int64);
        let schema = DataSchemaRefExt::create(vec![DataField::new(&sym.to_string(), ty)]);
        let col = Column::Number(NumberColumn::Int64(values.to_vec().into()));
        SExpr::create_leaf(Arc::new(
            ConstantTableScan {
                values: vec![col],
                num_rows: values.len(),
                schema,
                columns: ColumnSet::from([sym]),
            }
            .into(),
        ))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_fold_scalar_subquery_unit_isolation() -> Result<()> {
        let ctx = LiteTableContext::create().await?;
        let metadata = Metadata::default_ref();
        let left_sym = metadata
            .write()
            .add_derived_column("l".to_string(), DataType::Number(NumberDataType::Int64));
        let right_sym = metadata
            .write()
            .add_derived_column("r".to_string(), DataType::Number(NumberDataType::Int64));

        let left = const_scan(left_sym, &[1, 2]);
        let right = const_scan(right_sym, &[10, 20]);
        let single_join = SExpr::create_binary(
            Arc::new(
                Join {
                    join_type: JoinType::LeftSingle,
                    ..Join::default()
                }
                .into(),
            ),
            Arc::new(left.clone()),
            Arc::new(right.clone()),
        );

        // 1. Dead filter (`WHERE false`) skips folding and never invokes the executor.
        let mock = Arc::new(MockScalarExecutor {
            calls: AtomicUsize::new(0),
            result: Ok(Some(Scalar::Number(NumberScalar::Int64(10)))),
        });
        let opt_ctx =
            OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
                .set_sample_executor(Some(mock.clone()))
                .clone();
        opt_ctx.set_output_columns(Some(ColumnSet::from([left_sym, right_sym])));
        let dead = single_join.clone().build_unary(Filter {
            predicates: vec![
                ConstantExpr {
                    span: None,
                    value: Scalar::Boolean(false),
                }
                .into(),
            ],
        });
        let _ = FoldScalarSubqueryOptimizer::new(opt_ctx)
            .optimize(dead)
            .await?;
        assert_eq!(mock.calls.load(Ordering::SeqCst), 0);

        // 2. Identical (right, sym) folded twice in one pass hits memo and executes once.
        let dup_join = SExpr::create_binary(
            Arc::new(
                Join {
                    join_type: JoinType::Cross,
                    ..Join::default()
                }
                .into(),
            ),
            Arc::new(single_join.clone()),
            Arc::new(single_join.clone()),
        );
        let dedup_mock = Arc::new(MockScalarExecutor {
            calls: AtomicUsize::new(0),
            result: Ok(Some(Scalar::Number(NumberScalar::Int64(42)))),
        });
        let opt_ctx =
            OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
                .set_sample_executor(Some(dedup_mock.clone()))
                .clone();
        opt_ctx.set_output_columns(Some(ColumnSet::from([left_sym, right_sym])));
        let folded = FoldScalarSubqueryOptimizer::new(opt_ctx)
            .optimize(dup_join)
            .await?;
        assert_eq!(dedup_mock.calls.load(Ordering::SeqCst), 1);
        assert!(is_constant_dummy_scan(folded.left_child().right_child()));
        assert!(is_constant_dummy_scan(folded.right_child().right_child()));

        // 3. Abort error propagates out of FoldScalarSubqueryOptimizer.
        let abort_mock = Arc::new(MockScalarExecutor {
            calls: AtomicUsize::new(0),
            result: Err(ErrorCode::AbortedQuery("killed")),
        });
        let opt_ctx =
            OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
                .set_sample_executor(Some(abort_mock.clone()))
                .clone();
        opt_ctx.set_output_columns(Some(ColumnSet::from([left_sym, right_sym])));
        let err = FoldScalarSubqueryOptimizer::new(opt_ctx)
            .optimize(single_join)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::ABORTED_QUERY);
        assert_eq!(abort_mock.calls.load(Ordering::SeqCst), 1);

        Ok(())
    }
}
