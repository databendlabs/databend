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
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_base::runtime::spawn;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use super::JoinRelation;
use super::RelationId;
use super::algorithm::HyperDp;
use super::algorithm::JoinEdgeRef;
use super::algorithm::JoinNode;
use super::algorithm::JoinOrderModel;
use crate::ColumnSet;
use crate::IndexType;
use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::cost::row_width::BASE_ROW_BYTES;
use crate::optimizer::cost::row_width::combine_join_rows;
use crate::optimizer::cost::row_width::estimate_row_width;
use crate::optimizer::cost::row_width::summarize_s_expr;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::SExprVisitor;
use crate::optimizer::ir::StatContext;
use crate::optimizer::ir::StatInfo;
use crate::optimizer::ir::Statistics;
use crate::optimizer::ir::VisitAction;
use crate::optimizer::optimizers::rule::RuleFactory;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::Filter;
use crate::plans::Join;
use crate::plans::JoinEquiCondition;
use crate::plans::JoinType;
use crate::plans::MaterializedCTERef;
use crate::plans::RelOperator;

/// The join reorder algorithm follows the paper: Dynamic Programming Strikes Back
/// See the paper for more details.
pub struct DPhpyOptimizer {
    opt_ctx: Arc<OptimizerContext>,
    join_relations: Vec<JoinRelation>,
    // base table index -> index of join_relations
    table_index_map: HashMap<IndexType, RelationId>,
    // non-equi conditions
    filters: HashSet<Filter>,
    // Top-down projected columns required above the current join cluster.
    required_columns: Option<ColumnSet>,
}

#[derive(Clone)]
struct DPhypNodeState {
    s_expr: SExpr,
    /// Per-relation excess projected row bytes beyond `BASE_ROW_BYTES` (`(row_bytes - 512).max(0)`).
    /// Summing narrow (`<= 512 B`) base relations stays `0.0`, keeping standard multi-way star/snowflake
    /// join plans (e.g. TPC-H / TPC-DS) identical while scaling wide VARIANT / wide-schema relations.
    wide_excess_bytes: f64,
    base_rows: Option<f64>,
    precise_cardinality: Option<u64>,
}

struct BaseRelationCostMeta {
    wide_excess_bytes: f64,
    base_rows: Option<f64>,
    precise_cardinality: Option<u64>,
}

struct DPhypJoinOrderModel<'a> {
    join_relations: &'a [JoinRelation],
    relation_meta: Vec<BaseRelationCostMeta>,
    join_conditions: &'a [JoinEquiCondition],
    stat_context: &'a StatContext,
}

impl DPhypJoinOrderModel<'_> {
    fn effective_node_rows(node: &JoinNode<DPhypNodeState>) -> f64 {
        let est = node.cardinality().max(0.0);
        if est == 0.0
            && node.state().precise_cardinality.is_none()
            && let Some(b) = node.state().base_rows.filter(|&v| v > 0.0)
        {
            return (b * 0.01).max(1.0);
        }
        est
    }

    #[inline]
    fn node_width_factor(wide_excess_bytes: f64) -> f64 {
        if !wide_excess_bytes.is_finite() || wide_excess_bytes <= 0.0 {
            1.0
        } else {
            1.0 + wide_excess_bytes / BASE_ROW_BYTES
        }
    }

    fn node_build_weight(node: &JoinNode<DPhypNodeState>) -> f64 {
        Self::effective_node_rows(node) * Self::node_width_factor(node.state().wide_excess_bytes)
    }

    fn join_s_expr(
        &self,
        left: &JoinNode<DPhypNodeState>,
        right: &JoinNode<DPhypNodeState>,
        edge_refs: &[JoinEdgeRef],
    ) -> SExpr {
        let left_expr = left.state().s_expr.clone();
        let right_expr = right.state().s_expr.clone();
        let mut conditions = Vec::with_capacity(edge_refs.len());

        for edge_ref in edge_refs {
            let mut condition = self.join_conditions[edge_ref.id].clone();
            if edge_ref.reversed {
                std::mem::swap(&mut condition.left, &mut condition.right);
            }
            conditions.push(condition);
        }

        let join_type = if edge_refs.is_empty() {
            JoinType::Cross
        } else {
            JoinType::Inner
        };
        let rel_op = RelOperator::Join(Join {
            equi_conditions: conditions,
            non_equi_conditions: vec![],
            join_type,
            marker_index: None,
            from_correlated_subquery: false,
            mark_nulls_from_key: false,
            is_lateral: false,
            single_to_inner: None,
            build_side_cache_info: None,
            spatial_join: None,
            runtime_filters: vec![],
        });

        SExpr::create(
            Arc::new(rel_op),
            vec![Arc::new(left_expr), Arc::new(right_expr)],
            None,
            None,
            None,
        )
    }
}

impl JoinOrderModel for DPhypJoinOrderModel<'_> {
    type NodeState = DPhypNodeState;

    fn base_node(&self, relation: RelationId) -> Result<(f64, Self::NodeState)> {
        let meta = &self.relation_meta[relation];
        Ok((
            self.join_relations[relation].cardinality(self.stat_context)?,
            DPhypNodeState {
                s_expr: self.join_relations[relation].s_expr(),
                wide_excess_bytes: meta.wide_excess_bytes,
                base_rows: meta.base_rows,
                precise_cardinality: meta.precise_cardinality,
            },
        ))
    }

    fn join_node(
        &self,
        left: &JoinNode<Self::NodeState>,
        right: &JoinNode<Self::NodeState>,
        edge_refs: &[JoinEdgeRef],
    ) -> Result<(f64, Self::NodeState)> {
        let s_expr = self.join_s_expr(left, right, edge_refs);
        let stat = RelExpr::with_s_expr(&s_expr).derive_cardinality(self.stat_context)?;
        let join_type = if edge_refs.is_empty() {
            JoinType::Cross
        } else {
            JoinType::Inner
        };
        Ok((stat.cardinality, DPhypNodeState {
            s_expr,
            wide_excess_bytes: left.state().wide_excess_bytes + right.state().wide_excess_bytes,
            base_rows: combine_join_rows(
                join_type,
                left.state().base_rows,
                right.state().base_rows,
            ),
            precise_cardinality: stat.statistics.precise_cardinality,
        }))
    }

    fn join_cost(
        &self,
        left: &JoinNode<Self::NodeState>,
        right: &JoinNode<Self::NodeState>,
        edge_refs: &[JoinEdgeRef],
        cardinality: f64,
    ) -> Result<f64> {
        if edge_refs.is_empty() {
            Ok(left.cardinality() * right.cardinality())
        } else {
            let out_wide_excess = left.state().wide_excess_bytes + right.state().wide_excess_bytes;
            Ok(cardinality * Self::node_width_factor(out_wide_excess) + left.cost() + right.cost())
        }
    }

    fn should_flip_join_inputs(
        &self,
        left: &JoinNode<Self::NodeState>,
        right: &JoinNode<Self::NodeState>,
    ) -> bool {
        Self::node_build_weight(left) < Self::node_build_weight(right)
    }
}

impl DPhpyOptimizer {
    pub fn new(opt_ctx: Arc<OptimizerContext>) -> Self {
        let required_columns = opt_ctx.get_output_columns();
        Self::new_with_required_columns(opt_ctx, required_columns)
    }

    fn new_with_required_columns(
        opt_ctx: Arc<OptimizerContext>,
        required_columns: Option<ColumnSet>,
    ) -> Self {
        Self {
            opt_ctx,
            join_relations: vec![],
            table_index_map: Default::default(),
            filters: HashSet::new(),
            required_columns,
        }
    }

    /// Process children of a node in parallel
    async fn new_children(&mut self, s_expr: &SExpr) -> Result<SExpr> {
        let (left_req, right_req) = if matches!(s_expr.plan(), RelOperator::Sequence(_)) {
            (None, self.required_columns.clone())
        } else {
            let child_req = self.required_columns.as_ref().map(|req| {
                s_expr
                    .plan()
                    .derive_children_required_columns(s_expr.children.len(), req)
            });
            (
                child_req.as_ref().and_then(|v| v.first()).cloned(),
                child_req.as_ref().and_then(|v| v.get(1)).cloned(),
            )
        };

        // Parallel process children: start a new dphyp for each child.
        let left_expr = s_expr.children[0].clone();
        let opt_ctx = self.opt_ctx.clone();
        let left_res = spawn(async move {
            let mut dphyp = DPhpyOptimizer::new_with_required_columns(opt_ctx.clone(), left_req);
            (
                dphyp.optimize_async(&left_expr).await,
                dphyp.table_index_map,
            )
        });

        let right_expr = s_expr.children[1].clone();
        let opt_ctx = self.opt_ctx.clone();
        let right_res = spawn(async move {
            let mut dphyp = DPhpyOptimizer::new_with_required_columns(opt_ctx.clone(), right_req);
            (
                dphyp.optimize_async(&right_expr).await,
                dphyp.table_index_map,
            )
        });

        let left_res = left_res
            .await
            .map_err(|e| ErrorCode::TokioError(format!("Cannot join tokio job, err: {:?}", e)))?;
        let right_res = right_res
            .await
            .map_err(|e| ErrorCode::TokioError(format!("Cannot join tokio job, err: {:?}", e)))?;

        let left_expr = left_res.0?;
        let right_expr = right_res.0?;

        // Merge `table_index_map` of left and right into current `table_index_map`.
        let relation_idx = self.join_relations.len();
        for table_index in left_res.1.keys() {
            self.table_index_map.insert(*table_index, relation_idx);
        }
        for table_index in right_res.1.keys() {
            self.table_index_map.insert(*table_index, relation_idx);
        }

        Ok(s_expr.replace_children([Arc::new(left_expr), Arc::new(right_expr)]))
    }

    /// Process a subquery expression
    async fn process_subquery(&mut self, s_expr: &SExpr) -> Result<(Arc<SExpr>, bool)> {
        let mut dphyp = DPhpyOptimizer::new_with_required_columns(self.opt_ctx.clone(), None);
        let new_s_expr = Arc::new(dphyp.optimize_async(s_expr).await?);

        // Merge `table_index_map` of subquery into current `table_index_map`.
        let relation_idx = self.join_relations.len();
        for table_index in dphyp.table_index_map.keys() {
            self.table_index_map.insert(*table_index, relation_idx);
        }

        self.join_relations.push(JoinRelation::new(&new_s_expr));

        Ok((new_s_expr, true))
    }

    /// Process a scan node
    fn process_scan_node(
        &mut self,
        s_expr: &SExpr,
        join_relation: Option<&SExpr>,
    ) -> Result<(Arc<SExpr>, bool)> {
        let join_relation = if let Some(relation) = join_relation {
            // Check if relation contains filter, if exists, check if the filter in `filters`
            // If exists, remove it from `filters`
            self.check_filter(relation)?;
            JoinRelation::new(relation)
        } else {
            JoinRelation::new(s_expr)
        };

        if let RelOperator::Scan(op) = s_expr.plan() {
            self.table_index_map
                .insert(op.table_index, self.join_relations.len());
        }

        self.join_relations.push(join_relation);
        Ok((Arc::new(s_expr.clone()), true))
    }

    /// Check if an operator represents a subquery
    fn is_subquery_operator(op: &RelOperator) -> bool {
        matches!(
            op,
            RelOperator::EvalScalar(_)
                | RelOperator::Aggregate(_)
                | RelOperator::Sort(_)
                | RelOperator::Limit(_)
                | RelOperator::TopN(_)
                | RelOperator::ProjectSet(_)
                | RelOperator::Window(_)
                | RelOperator::WindowGroup(_)
                | RelOperator::Udf(_)
        )
    }

    /// Process a join node
    async fn process_join_node(
        &mut self,
        s_expr: &SExpr,
        join_conditions: &mut Vec<JoinEquiCondition>,
    ) -> Result<(Arc<SExpr>, bool)> {
        let op = match s_expr.plan() {
            RelOperator::Join(op) => op,
            _ => unreachable!(),
        };

        // Skip if build side cache info is present
        if op.build_side_cache_info.is_some() {
            return Ok((Arc::new(s_expr.clone()), true));
        }
        if op.join_type.is_any_join() {
            return Ok((Arc::new(s_expr.clone()), true));
        }

        // Check if it's an inner join
        let mut is_inner_join =
            matches!(op.join_type, JoinType::Inner) || op.join_type == JoinType::Cross;

        // Check if children are subqueries
        let left_op = s_expr.child(0)?.plan.as_ref();
        let right_op = s_expr.child(1)?.plan.as_ref();
        let left_is_subquery = Self::is_subquery_operator(left_op);
        let right_is_subquery = Self::is_subquery_operator(right_op);

        // Add join conditions
        for condition in op.equi_conditions.iter() {
            let left_used_tables = condition.left.used_tables()?;
            let right_used_tables = condition.right.used_tables()?;

            if left_used_tables.is_empty() || right_used_tables.is_empty() {
                is_inner_join = false;
                break;
            }

            join_conditions.push(condition.clone());
        }

        // Add non-equi conditions to filters
        if !op.non_equi_conditions.is_empty() {
            let filter = Filter {
                predicates: op.non_equi_conditions.clone(),
            };
            self.filters.insert(filter);
        }

        if !is_inner_join {
            // For non-inner joins, process children in parallel
            let new_s_expr = self.new_children(s_expr).await?;
            self.join_relations.push(JoinRelation::new(&new_s_expr));
            return Ok((Arc::new(new_s_expr), true));
        }

        // Process left and right children
        let left_res = self
            .get_base_relations(
                s_expr.child(0)?,
                join_conditions,
                true,
                None,
                left_is_subquery,
            )
            .await?;

        let right_res = self
            .get_base_relations(
                s_expr.child(1)?,
                join_conditions,
                true,
                None,
                right_is_subquery,
            )
            .await?;

        let new_s_expr = Arc::new(s_expr.replace_children([left_res.0, right_res.0]));
        Ok((new_s_expr, left_res.1 && right_res.1))
    }

    async fn process_sequence_node(&mut self, s_expr: &SExpr) -> Result<(Arc<SExpr>, bool)> {
        let mut left_dphyp = DPhpyOptimizer::new_with_required_columns(self.opt_ctx.clone(), None);
        let left_expr = left_dphyp.optimize_async(s_expr.left_child()).await?;

        let mut cte_stats = HashMap::new();
        Self::collect_materialized_cte_stats(
            &left_expr,
            &mut cte_stats,
            self.opt_ctx.get_stat_context(),
        )?;
        let (right_child, _) =
            Self::sync_materialized_cte_ref_stats(s_expr.right_child(), &cte_stats)?;

        let mut right_dphyp = DPhpyOptimizer::new_with_required_columns(
            self.opt_ctx.clone(),
            self.required_columns.clone(),
        );
        let right_expr = right_dphyp.optimize_async(&right_child).await?;

        // Merge table_index_map from right child into current table_index_map
        let relation_idx = self.join_relations.len();
        for table_index in right_dphyp.table_index_map.keys() {
            self.table_index_map.insert(*table_index, relation_idx);
        }

        let new_s_expr = s_expr.replace_children([Arc::new(left_expr), Arc::new(right_expr)]);
        self.join_relations.push(JoinRelation::new(&new_s_expr));
        Ok((Arc::new(new_s_expr), true))
    }

    fn collect_materialized_cte_stats(
        s_expr: &SExpr,
        cte_stats: &mut HashMap<String, Arc<StatInfo>>,
        stat_context: &StatContext,
    ) -> Result<()> {
        struct StatsCollector<'a> {
            cte_stats: &'a mut HashMap<String, Arc<StatInfo>>,
            stat_context: &'a StatContext,
        }

        impl SExprVisitor for StatsCollector<'_> {
            fn visit(&mut self, expr: &SExpr) -> Result<VisitAction> {
                if let RelOperator::MaterializedCTE(cte) = expr.plan() {
                    let stat_info = RelExpr::with_s_expr(expr.unary_child())
                        .derive_cardinality(self.stat_context)?;
                    self.cte_stats.insert(cte.cte_name.clone(), stat_info);
                }

                Ok(VisitAction::Continue)
            }
        }

        s_expr
            .accept(&mut StatsCollector {
                cte_stats,
                stat_context,
            })
            .map(|_| ())
    }

    fn remap_materialized_cte_ref_stat_info(
        cte_ref: &MaterializedCTERef,
        producer_stat_info: &Arc<StatInfo>,
    ) -> Arc<StatInfo> {
        let producer_to_ref = cte_ref
            .column_mapping
            .iter()
            .map(|(ref_col, producer_col)| (*producer_col, *ref_col))
            .collect::<HashMap<_, _>>();
        let column_stats = producer_stat_info
            .statistics
            .column_stats
            .iter()
            .filter_map(|(producer_col, stat)| {
                producer_to_ref
                    .get(producer_col)
                    .map(|ref_col| (*ref_col, stat.clone()))
            })
            .collect();

        Arc::new(StatInfo {
            cardinality: producer_stat_info.cardinality,
            statistics: Statistics {
                precise_cardinality: producer_stat_info.statistics.precise_cardinality,
                column_stats,
                top_n: Default::default(),
                count_min_sketch: Default::default(),
            },
        })
    }

    fn sync_materialized_cte_ref_stats(
        s_expr: &SExpr,
        cte_stats: &HashMap<String, Arc<StatInfo>>,
    ) -> Result<(SExpr, bool)> {
        struct StatsSyncer<'a> {
            cte_stats: &'a HashMap<String, Arc<StatInfo>>,
            changed: bool,
        }

        impl SExprVisitor for StatsSyncer<'_> {
            fn visit(&mut self, expr: &SExpr) -> Result<VisitAction> {
                if let RelOperator::MaterializedCTERef(cte_ref) = expr.plan()
                    && let Some(producer_stat_info) = self.cte_stats.get(&cte_ref.cte_name)
                {
                    let mut new_cte_ref = cte_ref.clone();
                    new_cte_ref.stat_info =
                        Some(DPhpyOptimizer::remap_materialized_cte_ref_stat_info(
                            cte_ref,
                            producer_stat_info,
                        ));
                    self.changed = true;
                    return Ok(VisitAction::Replace(expr.replace_plan(Arc::new(
                        RelOperator::MaterializedCTERef(new_cte_ref),
                    ))));
                }

                Ok(VisitAction::Continue)
            }
        }

        let mut visitor = StatsSyncer {
            cte_stats,
            changed: false,
        };
        let result = s_expr
            .accept(&mut visitor)?
            .unwrap_or_else(|| s_expr.clone());
        Ok((result, visitor.changed))
    }

    fn sync_materialized_cte_ref_stats_in_sequences(
        s_expr: &SExpr,
        stat_context: &StatContext,
    ) -> Result<(SExpr, bool)> {
        struct InSequencesStatsSyncer<'a> {
            changed: bool,
            stat_context: &'a StatContext,
        }

        impl SExprVisitor for InSequencesStatsSyncer<'_> {
            fn visit(&mut self, expr: &SExpr) -> Result<VisitAction> {
                if !matches!(expr.plan(), RelOperator::Sequence(_)) {
                    return Ok(VisitAction::Continue);
                }

                let (left_expr, left_changed) =
                    DPhpyOptimizer::sync_materialized_cte_ref_stats_in_sequences(
                        expr.left_child(),
                        self.stat_context,
                    )?;

                let mut cte_stats = HashMap::new();
                DPhpyOptimizer::collect_materialized_cte_stats(
                    &left_expr,
                    &mut cte_stats,
                    self.stat_context,
                )?;
                let (right_expr, right_synced) = DPhpyOptimizer::sync_materialized_cte_ref_stats(
                    expr.right_child(),
                    &cte_stats,
                )?;
                let (right_expr, right_changed) =
                    DPhpyOptimizer::sync_materialized_cte_ref_stats_in_sequences(
                        &right_expr,
                        self.stat_context,
                    )?;

                let changed = left_changed || right_synced || right_changed;
                self.changed |= changed;

                if changed {
                    Ok(VisitAction::Replace(expr.replace_children([
                        Arc::new(left_expr),
                        Arc::new(right_expr),
                    ])))
                } else {
                    Ok(VisitAction::SkipChildren)
                }
            }
        }

        let mut visitor = InSequencesStatsSyncer {
            changed: false,
            stat_context,
        };
        let result = s_expr
            .accept(&mut visitor)?
            .unwrap_or_else(|| s_expr.clone());
        Ok((result, visitor.changed))
    }

    fn process_cte_consumer_node(
        &mut self,
        s_expr: &SExpr,
        join_relation: Option<&SExpr>,
    ) -> Result<(Arc<SExpr>, bool)> {
        let cte_consumer = match s_expr.plan() {
            RelOperator::MaterializedCTERef(consumer) => consumer,
            _ => unreachable!(),
        };

        let join_relation = if let Some(relation) = join_relation {
            // Check if relation contains filter, if exists, check if the filter in `filters`
            // If exists, remove it from `filters`
            self.check_filter(relation)?;
            JoinRelation::new(relation)
        } else {
            JoinRelation::new(s_expr)
        };

        // Map table indexes before adding to join_relations
        self.collect_table_indexes(&cte_consumer.def)?;

        self.join_relations.push(join_relation);
        Ok((Arc::new(s_expr.clone()), true))
    }

    fn collect_table_indexes(&mut self, s_expr: &SExpr) -> Result<()> {
        struct TableIndexCollector<'a> {
            relation_idx: RelationId,
            table_index_map: &'a mut HashMap<IndexType, RelationId>,
        }

        impl SExprVisitor for TableIndexCollector<'_> {
            fn visit(&mut self, expr: &SExpr) -> Result<VisitAction> {
                match expr.plan() {
                    RelOperator::Scan(scan) => {
                        self.table_index_map
                            .insert(scan.table_index, self.relation_idx);
                    }
                    RelOperator::MaterializedCTERef(cte_consumer) => {
                        cte_consumer.def.accept(self)?;
                    }
                    _ => {}
                }

                Ok(VisitAction::Continue)
            }
        }

        let mut collector = TableIndexCollector {
            relation_idx: self.join_relations.len(),
            table_index_map: &mut self.table_index_map,
        };
        s_expr.accept(&mut collector)?;
        Ok(())
    }

    /// Process a unary operator node
    async fn process_unary_node(
        &mut self,
        s_expr: &SExpr,
        join_conditions: &mut Vec<JoinEquiCondition>,
        join_child: bool,
        join_relation: Option<&SExpr>,
    ) -> Result<(Arc<SExpr>, bool)> {
        // If plan is filter, save it
        if let RelOperator::Filter(op) = s_expr.plan.as_ref() {
            if join_child {
                self.filters.insert(op.clone());
            }
        }

        let (child, optimized) = if join_child {
            self.get_base_relations(
                s_expr.unary_child(),
                join_conditions,
                true,
                join_relation.or(Some(s_expr)),
                false,
            )
            .await?
        } else {
            if matches!(s_expr.plan(), RelOperator::MaterializedCTE(_)) {
                self.required_columns = None;
            } else if let Some(req) = self.required_columns.take() {
                self.required_columns = s_expr
                    .plan()
                    .derive_children_required_columns(1, &req)
                    .into_iter()
                    .next();
            }
            self.get_base_relations(s_expr.unary_child(), join_conditions, false, None, false)
                .await?
        };

        Ok((s_expr.replace_children([child]).into(), optimized))
    }

    /// Process a union all node
    async fn process_union_all_node(&mut self, s_expr: &SExpr) -> Result<(Arc<SExpr>, bool)> {
        let new_s_expr = self.new_children(s_expr).await?;
        self.join_relations.push(JoinRelation::new(&new_s_expr));
        Ok((Arc::new(new_s_expr), true))
    }

    /// Traverse the s_expr and get all base relations and join conditions
    #[async_recursion::async_recursion(# [recursive::recursive])]
    async fn get_base_relations(
        &mut self,
        s_expr: &SExpr,
        join_conditions: &mut Vec<JoinEquiCondition>,
        join_child: bool,
        join_relation: Option<&SExpr>,
        is_subquery: bool,
    ) -> Result<(Arc<SExpr>, bool)> {
        if is_subquery {
            return self.process_subquery(s_expr).await;
        }

        match s_expr.plan() {
            RelOperator::Scan(_) => self.process_scan_node(s_expr, join_relation),

            RelOperator::Join(_) => self.process_join_node(s_expr, join_conditions).await,

            RelOperator::Sequence(_) => self.process_sequence_node(s_expr).await,
            RelOperator::MaterializedCTERef(_) => {
                self.process_cte_consumer_node(s_expr, join_relation)
            }

            RelOperator::ProjectSet(_)
            | RelOperator::Aggregate(_)
            | RelOperator::Sort(_)
            | RelOperator::Limit(_)
            | RelOperator::TopN(_)
            | RelOperator::EvalScalar(_)
            | RelOperator::Window(_)
            | RelOperator::WindowGroup(_)
            | RelOperator::Udf(_)
            | RelOperator::Filter(_)
            | RelOperator::MaterializedCTE(_) => {
                self.process_unary_node(s_expr, join_conditions, join_child, join_relation)
                    .await
            }

            RelOperator::UnionAll(_) => self.process_union_all_node(s_expr).await,

            RelOperator::DummyTableScan(_)
            | RelOperator::ConstantTableScan(_)
            | RelOperator::ExpressionScan(_)
            | RelOperator::CacheScan(_)
            | RelOperator::AsyncFunction(_)
            | RelOperator::RecursiveCteScan(_)
            | RelOperator::Mutation(_)
            | RelOperator::MutationSource(_)
            | RelOperator::CompactBlock(_) => Ok((Arc::new(s_expr.clone()), true)),
        }
    }

    /// The input plan tree has been optimized by heuristic optimizer
    /// So filters have pushed down join and cross join has been converted to inner join as possible as we can
    /// The output plan will have optimal join order theoretically
    pub async fn optimize_async(&mut self, s_expr: &SExpr) -> Result<SExpr> {
        if !self.opt_ctx.get_enable_dphyp() || !self.opt_ctx.get_enable_join_reorder() {
            let (s_expr, _) = Self::sync_materialized_cte_ref_stats_in_sequences(
                s_expr,
                self.opt_ctx.get_stat_context(),
            )?;
            return Ok(s_expr);
        }

        // Firstly, we need to extract all join conditions and base tables
        let mut join_conditions = vec![];
        let (s_expr, optimized) = self
            .get_base_relations(s_expr, &mut join_conditions, false, None, false)
            .await?;

        if !optimized {
            self.opt_ctx.set_flag("dphyp_optimized", false);
            return Ok(Arc::unwrap_or_clone(s_expr));
        }

        if self.join_relations.len() == 1 || join_conditions.is_empty() {
            self.opt_ctx.set_flag("dphyp_optimized", true);
            return Ok(Arc::unwrap_or_clone(s_expr));
        }

        let stat_context = self.opt_ctx.get_stat_context();
        let cluster_required = self.required_columns.clone().map(|mut req| {
            for condition in &join_conditions {
                condition.left.collect_used_columns(&mut req);
                condition.right.collect_used_columns(&mut req);
            }
            for filter in &self.filters {
                for pred in &filter.predicates {
                    pred.collect_used_columns(&mut req);
                }
            }
            req
        });
        let mut relation_meta = Vec::with_capacity(self.join_relations.len());
        for rel in &self.join_relations {
            let rel_expr_node = rel.s_expr();
            let rel_view = RelExpr::with_s_expr(&rel_expr_node);
            let stat = rel_view.derive_cardinality(stat_context)?;
            let prop = rel_view.derive_relational_prop()?;
            let live_cols = if let Some(req) = &cluster_required {
                let mut cols = prop.output_columns.clone();
                cols.retain(|c| req.contains(c));
                cols
            } else {
                prop.output_columns.clone()
            };
            let sum = summarize_s_expr(&rel_expr_node);
            let width = estimate_row_width(&live_cols, Some(&stat), &sum);
            relation_meta.push(BaseRelationCostMeta {
                wide_excess_bytes: (width.row_bytes - BASE_ROW_BYTES).max(0.0),
                base_rows: sum.base_rows,
                precise_cardinality: stat.statistics.precise_cardinality,
            });
        }

        let model = DPhypJoinOrderModel {
            join_relations: &self.join_relations,
            relation_meta,
            join_conditions: &join_conditions,
            stat_context,
        };
        let mut hyper_dp = HyperDp::new(self.join_relations.len(), &model);

        if !self.build_join_order_edges(&mut hyper_dp, &join_conditions)? {
            self.opt_ctx.set_flag("dphyp_optimized", false);
            return Ok(Arc::unwrap_or_clone(s_expr));
        }

        if let Some(join_state) = hyper_dp.find_best_order()? {
            let join_expr = self.apply_filters(&join_state.s_expr)?;
            let new_s_expr = Self::replace_join_expr(&join_expr, &s_expr)?;
            self.opt_ctx.set_flag("dphyp_optimized", true);
            Ok(new_s_expr)
        } else {
            // Maybe exist cross join, which make graph disconnected
            self.opt_ctx.set_flag("dphyp_optimized", false);
            Ok(Arc::unwrap_or_clone(s_expr))
        }
    }

    fn build_join_order_edges(
        &self,
        hyper_dp: &mut HyperDp<'_, DPhypJoinOrderModel<'_>>,
        join_conditions: &[JoinEquiCondition],
    ) -> Result<bool> {
        for (edge_id, condition) in join_conditions.iter().enumerate() {
            let mut left_relation_set = HashSet::new();
            let mut right_relation_set = HashSet::new();

            let left_used_tables = condition.left.used_tables()?;
            for table in left_used_tables.iter() {
                left_relation_set.insert(self.table_index_map[table]);
            }

            let right_used_tables = condition.right.used_tables()?;
            for table in right_used_tables.iter() {
                right_relation_set.insert(self.table_index_map[table]);
            }

            if left_relation_set.is_empty() || right_relation_set.is_empty() {
                return Ok(false);
            }
            if left_relation_set.is_disjoint(&right_relation_set) {
                hyper_dp.add_edge(&left_relation_set, &right_relation_set, edge_id)?;
            }
        }

        Ok(true)
    }

    /// Apply filters to the optimized plan
    fn apply_filters(&self, s_expr: &SExpr) -> Result<SExpr> {
        if self.filters.is_empty() {
            return Ok(s_expr.clone());
        }

        // Add filters to `s_expr`, then push down filters if possible
        let mut predicates = vec![];
        for filter in self.filters.iter() {
            predicates.extend(filter.clone().predicates.iter().cloned())
        }

        let mut new_s_expr = SExpr::create_unary(
            Arc::new(RelOperator::Filter(Filter { predicates })),
            Arc::new(s_expr.clone()),
        );

        // Push down filters
        new_s_expr = self.push_down_filter(&new_s_expr)?;

        // Remove empty filter
        if let RelOperator::Filter(filter) = new_s_expr.plan.as_ref() {
            if filter.predicates.is_empty() {
                new_s_expr = new_s_expr.child(0)?.clone();
            }
        }

        Ok(new_s_expr)
    }

    /// Replace the join expression in the plan tree.
    fn replace_join_expr(join_expr: &SExpr, s_expr: &SExpr) -> Result<SExpr> {
        struct JoinExprReplacer<'a> {
            join_expr: &'a SExpr,
            replaced: bool,
        }

        impl SExprVisitor for JoinExprReplacer<'_> {
            fn visit(&mut self, expr: &SExpr) -> Result<VisitAction> {
                if self.replaced {
                    return Ok(VisitAction::SkipChildren);
                }

                if matches!(expr.plan(), RelOperator::Join(_)) {
                    self.replaced = true;
                    return Ok(VisitAction::Replace(self.join_expr.clone()));
                }

                Ok(VisitAction::Continue)
            }
        }

        let result = s_expr.accept(&mut JoinExprReplacer {
            join_expr,
            replaced: false,
        })?;
        result.ok_or_else(|| {
            ErrorCode::Internal(
                "DPhyp replaced a join, but the expression tree was not rebuilt".to_string(),
            )
        })
    }

    /// Check if a filter exists in the expression and remove it from filters set
    fn check_filter(&mut self, expr: &SExpr) -> Result<()> {
        struct FilterChecker<'a> {
            filters: &'a mut HashSet<Filter>,
        }

        impl SExprVisitor for FilterChecker<'_> {
            fn visit(&mut self, expr: &SExpr) -> Result<VisitAction> {
                if let RelOperator::Filter(filter) = expr.plan.as_ref() {
                    self.filters.remove(filter);
                }

                Ok(VisitAction::Continue)
            }
        }

        expr.accept(&mut FilterChecker {
            filters: &mut self.filters,
        })?;
        Ok(())
    }

    /// Push down filters to lower levels in the plan tree
    fn push_down_filter(&self, s_expr: &SExpr) -> Result<SExpr> {
        struct FilterPushDownVisitor<'a> {
            optimizer: &'a DPhpyOptimizer,
        }

        impl SExprVisitor for FilterPushDownVisitor<'_> {
            fn visit(&mut self, _expr: &SExpr) -> Result<VisitAction> {
                Ok(VisitAction::Continue)
            }

            fn post_visit(&mut self, expr: &SExpr) -> Result<VisitAction> {
                let result = self.optimizer.apply_rule(expr)?;
                if result == *expr {
                    Ok(VisitAction::Continue)
                } else {
                    Ok(VisitAction::Replace(result))
                }
            }
        }

        Ok(s_expr
            .accept(&mut FilterPushDownVisitor { optimizer: self })?
            .unwrap_or_else(|| s_expr.clone()))
    }

    /// Apply a specific optimization rule to the expression
    fn apply_rule(&self, s_expr: &SExpr) -> Result<SExpr> {
        let mut s_expr = s_expr.clone();
        let rule = RuleFactory::create_rule(RuleID::PushDownFilterJoin, self.opt_ctx.clone())?;
        let mut state = TransformResult::new();

        for (idx, matcher) in rule.matchers().iter().enumerate() {
            if matcher.matches(&s_expr) && !s_expr.applied_rule(&rule.id()) {
                s_expr.set_applied_rule(&rule.id());
                rule.apply_matcher(idx, &s_expr, &mut state)?;

                if !state.results().is_empty() {
                    // Recursive optimize the result
                    let result = &state.results()[0];
                    let optimized_result = self.push_down_filter(result)?;
                    return Ok(optimized_result);
                }

                break;
            }
        }

        Ok(s_expr)
    }
}

#[async_trait::async_trait]
impl Optimizer for DPhpyOptimizer {
    fn name(&self) -> String {
        "DPhpyOptimizer".to_string()
    }

    async fn optimize(&mut self, s_expr: SExpr) -> Result<SExpr> {
        self.optimize_async(&s_expr).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use databend_common_expression::Scalar;

    use super::*;
    use crate::plans::ConstantExpr;
    use crate::plans::DummyTableScan;
    use crate::plans::MaterializedCTE;
    use crate::plans::MaterializedCTERef;
    use crate::plans::Sequence;

    fn bool_constant(value: bool) -> crate::ScalarExpr {
        ConstantExpr {
            span: None,
            value: Scalar::Boolean(value),
        }
        .into()
    }

    #[test]
    fn test_sync_materialized_cte_ref_updates_consumer_stats() {
        let old_def = SExpr::create_leaf(DummyTableScan::new());
        let new_def = SExpr::create_unary(
            Filter {
                predicates: vec![bool_constant(false)],
            },
            Arc::new(old_def.clone()),
        );

        let producer = SExpr::create_unary(
            MaterializedCTE::new("cte".to_string(), None),
            Arc::new(new_def),
        );
        let consumer = SExpr::create_leaf(RelOperator::MaterializedCTERef(MaterializedCTERef {
            cte_name: "cte".to_string(),
            output_columns: vec![],
            def: old_def.clone(),
            column_mapping: HashMap::new(),
            stat_info: None,
        }));
        let query = SExpr::create_unary(
            Filter {
                predicates: vec![bool_constant(true)],
            },
            Arc::new(consumer),
        );

        let mut cte_stats = HashMap::new();
        DPhpyOptimizer::collect_materialized_cte_stats(
            &producer,
            &mut cte_stats,
            &StatContext::without_settings(Default::default()),
        )
        .unwrap();

        let (optimized, changed) =
            DPhpyOptimizer::sync_materialized_cte_ref_stats(&query, &cte_stats).unwrap();

        assert!(changed);
        let consumer = optimized.child(0).unwrap();
        let RelOperator::MaterializedCTERef(cte_ref) = consumer.plan() else {
            panic!("expected materialized cte ref");
        };

        assert_eq!(cte_ref.def, old_def);
        assert_eq!(cte_ref.stat_info.as_ref().unwrap().cardinality, 0.0);
    }

    #[test]
    fn test_sync_materialized_cte_ref_in_sequences_without_join_reorder() {
        let old_def = SExpr::create_leaf(DummyTableScan::new());
        let new_def = SExpr::create_unary(
            Filter {
                predicates: vec![bool_constant(false)],
            },
            Arc::new(old_def.clone()),
        );

        let producer = SExpr::create_unary(
            MaterializedCTE::new("cte".to_string(), None),
            Arc::new(new_def),
        );
        let consumer = SExpr::create_leaf(RelOperator::MaterializedCTERef(MaterializedCTERef {
            cte_name: "cte".to_string(),
            output_columns: vec![],
            def: old_def.clone(),
            column_mapping: HashMap::new(),
            stat_info: None,
        }));
        let root = SExpr::create_binary(Sequence, Arc::new(producer), Arc::new(consumer));

        let (optimized, changed) = DPhpyOptimizer::sync_materialized_cte_ref_stats_in_sequences(
            &root,
            &StatContext::without_settings(Default::default()),
        )
        .unwrap();

        assert!(changed);
        let consumer = optimized.child(1).unwrap();
        let RelOperator::MaterializedCTERef(cte_ref) = consumer.plan() else {
            panic!("expected materialized cte ref");
        };

        assert_eq!(cte_ref.def, old_def);
        assert_eq!(cte_ref.stat_info.as_ref().unwrap().cardinality, 0.0);
    }

    #[test]
    fn test_sync_materialized_cte_ref_keeps_unmatched_consumer_stats() {
        let old_def = SExpr::create_leaf(DummyTableScan::new());
        let producer = SExpr::create_unary(
            MaterializedCTE::new("cte".to_string(), None),
            Arc::new(old_def.clone()),
        );
        let consumer = SExpr::create_leaf(RelOperator::MaterializedCTERef(MaterializedCTERef {
            cte_name: "other_cte".to_string(),
            output_columns: vec![],
            def: old_def.clone(),
            column_mapping: HashMap::new(),
            stat_info: None,
        }));

        let mut cte_stats = HashMap::new();
        DPhpyOptimizer::collect_materialized_cte_stats(
            &producer,
            &mut cte_stats,
            &StatContext::without_settings(Default::default()),
        )
        .unwrap();

        let (optimized, changed) =
            DPhpyOptimizer::sync_materialized_cte_ref_stats(&consumer, &cte_stats).unwrap();

        assert!(!changed);
        let RelOperator::MaterializedCTERef(cte_ref) = optimized.plan() else {
            panic!("expected materialized cte ref");
        };

        assert_eq!(cte_ref.def, old_def);
        assert!(cte_ref.stat_info.is_none());
    }
}
