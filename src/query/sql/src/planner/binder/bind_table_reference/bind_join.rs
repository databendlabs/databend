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

use std::collections::HashSet;
use std::sync::Arc;

use async_recursion::async_recursion;
use databend_common_ast::Span;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::JoinCondition;
use databend_common_ast::ast::JoinOperator;
use databend_common_ast::ast::TableReference;
use databend_common_ast::ast::split_conjunctions_expr;
use databend_common_ast::ast::split_equivalent_predicate_expr;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::auto_cast_rules::is_auto_try_cast;

use crate::BindContext;
use crate::ColumnBinding;
use crate::ColumnSet;
use crate::MetadataRef;
use crate::Symbol;
use crate::binder::Any;
use crate::binder::JoinPredicate;
use crate::binder::Visibility;
use crate::binder::reject_grouping_functions;
use crate::binder::wrap_nullable;
use crate::normalize_identifier;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::operator::FlattenInfo;
use crate::optimizer::optimizers::operator::SubqueryDecorrelatorOptimizer;
use crate::optimizer::optimizers::rule::is_true;
use crate::planner::binder::Binder;
use crate::planner::binder::scalar::ScalarBinder;
use crate::planner::semantic::NameResolutionContext;
use crate::plans::BoundColumnRef;
use crate::plans::CastExpr;
use crate::plans::EvalScalar;
use crate::plans::Filter;
use crate::plans::FunctionCall;
use crate::plans::HashJoinBuildCacheInfo;
use crate::plans::Join;
use crate::plans::JoinEquiCondition;
use crate::plans::JoinKeyType;
use crate::plans::JoinType;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;
use crate::plans::Visitor;

pub struct JoinConditions {
    pub(crate) left_conditions: Vec<ScalarExpr>,
    pub(crate) right_conditions: Vec<ScalarExpr>,
    pub(crate) non_equi_conditions: Vec<ScalarExpr>,
    pub(crate) other_conditions: Vec<ScalarExpr>,
}

const ASOF_USING_RANGE_FUNC: &str = "gte";

impl Binder {
    pub(crate) fn bind_join(
        &mut self,
        bind_context: &mut BindContext,
        join: &databend_common_ast::ast::Join,
    ) -> Result<(SExpr, BindContext)> {
        let tables_before_left = self.metadata.read().tables().len();
        let (left_child, mut left_context) = self.bind_table_reference(bind_context, &join.left)?;
        let mut left_column_bindings = left_context.columns.clone();

        let cache_column_bindings = left_column_bindings.clone();
        let mut cache_column_indexes = Vec::with_capacity(cache_column_bindings.len());
        for column in cache_column_bindings.iter() {
            cache_column_indexes.push(column.index);
        }
        let cache_idx = self
            .expression_scan_context
            .add_hash_join_build_cache(cache_column_bindings, cache_column_indexes);

        if join.right.is_lateral_table_function() {
            return self.bind_lateral_table_function_join(&mut left_context, left_child, join);
        }
        let tables_before_right = self.metadata.read().tables().len();
        let (right_child, mut right_context) = if join.right.is_lateral_subquery() {
            self.bind_table_reference(&mut left_context, &join.right)?
        } else {
            // Merge cte info from left context to `bind_context`
            bind_context
                .cte_context
                .merge(left_context.cte_context.clone());
            self.bind_table_reference(bind_context, &join.right)?
        };
        let tables_after_right = self.metadata.read().tables().len();

        let mut right_column_bindings = right_context.columns.clone();

        let mut bind_context = bind_context.replace();
        bind_context.allow_virtual_column =
            left_context.allow_virtual_column || right_context.allow_virtual_column;
        bind_context
            .null_padded_tables
            .extend(left_context.null_padded_tables.iter().copied());
        bind_context
            .null_padded_tables
            .extend(right_context.null_padded_tables.iter().copied());

        self.check_table_name_and_condition(
            &left_column_bindings,
            &right_column_bindings,
            &join.op,
            &join.condition,
        )?;

        let mut left_derived_scalars = Vec::new();
        let mut right_derived_scalars = Vec::new();
        self.replace_column_bindings(
            &join.op,
            &mut left_derived_scalars,
            &mut left_column_bindings,
            tables_before_left..tables_before_right,
            &mut right_derived_scalars,
            &mut right_column_bindings,
            tables_before_right..tables_after_right,
        );
        if join.right.is_lateral_subquery()
            && matches!(join.op, JoinOperator::LeftOuter | JoinOperator::FullOuter)
        {
            self.separate_lateral_outer_columns(
                &left_column_bindings,
                &mut right_derived_scalars,
                &mut right_column_bindings,
            );
        }

        let join_conditions = self.generate_join_condition(
            &mut bind_context,
            &join.op,
            &join.condition,
            &left_column_bindings,
            &right_column_bindings,
        )?;

        left_context.columns = left_column_bindings;
        right_context.columns = right_column_bindings;

        // If there are derived nullable columns, add additional EvalScalar plan
        let left_child = if !left_derived_scalars.is_empty() {
            let eval_scalar = EvalScalar {
                items: left_derived_scalars,
            };
            SExpr::create_unary(Arc::new(eval_scalar.into()), Arc::new(left_child))
        } else {
            left_child
        };
        let right_child = if !right_derived_scalars.is_empty() {
            let eval_scalar = EvalScalar {
                items: right_derived_scalars,
            };
            SExpr::create_unary(Arc::new(eval_scalar.into()), Arc::new(right_child))
        } else {
            right_child
        };

        let build_side_cache_info = self.expression_scan_context.generate_cache_info(cache_idx);

        let join_type = join_type(&join.op);
        let (s_expr, replacements) = self.bind_join_with_type(
            join_type,
            join_conditions,
            (left_child, &mut left_context),
            (right_child, &mut right_context),
            vec![],
            build_side_cache_info,
        )?;

        let mut bind_context = join_bind_context(
            join_type,
            bind_context,
            left_context.clone(),
            right_context.clone(),
        );
        replacements.apply(&mut bind_context);

        bind_context
            .cte_context
            .set_cte_context(right_context.cte_context);
        Ok((s_expr, bind_context))
    }

    /// Bind `<left> JOIN LATERAL <table function>`. The function is evaluated by a `ProjectSet`
    /// over the left side rather than by a join, so only the joins it can express are accepted.
    fn bind_lateral_table_function_join(
        &mut self,
        left_context: &mut BindContext,
        left_child: SExpr,
        join: &databend_common_ast::ast::Join,
    ) -> Result<(SExpr, BindContext)> {
        check_join_condition(&join.op, &join.condition)?;

        let span = match join.right.as_ref() {
            TableReference::TableFunction { span, .. } => *span,
            _ => None,
        };
        let unsupported =
            |message: &str| ErrorCode::Unimplemented(message.to_string()).set_span(span);
        let outer = match (&join.op, &join.condition) {
            (_, JoinCondition::Using(_) | JoinCondition::Natural) => {
                return Err(unsupported(
                    "USING and NATURAL are not supported for a join with a lateral table function, use ON or WHERE instead",
                ));
            }
            (JoinOperator::Inner | JoinOperator::CrossJoin, _) => false,
            (JoinOperator::LeftOuter, _) => true,
            _ => {
                return Err(unsupported(
                    "A lateral table function can only be the right side of an INNER, CROSS or LEFT join",
                ));
            }
        };

        let (s_expr, mut bind_context) =
            self.bind_lateral_table_function(left_context, left_child, &join.right, outer)?;
        let JoinCondition::On(condition) = &join.condition else {
            return Ok((s_expr, bind_context));
        };

        // The ON condition of an inner join is equivalent to a filter on the joined rows.
        let (filtered, predicate) =
            self.bind_where(&mut bind_context, &[], condition, s_expr.clone())?;
        if is_true(&predicate) {
            return Ok((s_expr, bind_context));
        }
        if outer {
            return Err(unsupported(
                "LEFT JOIN with a lateral table function only supports ON TRUE, wrap the function in a subquery to use other conditions: LEFT JOIN LATERAL (SELECT * FROM <function>) ON <condition>",
            ));
        }
        Ok((filtered, bind_context))
    }

    // TODO: unify this function with bind_join
    #[async_recursion(#[recursive::recursive])]
    pub(crate) async fn bind_merge_into_join(
        &mut self,
        bind_context: &mut BindContext,
        mut left_context: BindContext,
        mut right_context: BindContext,
        left_child: SExpr,
        right_child: SExpr,
        join_op: JoinOperator,
        join_condition: JoinCondition,
    ) -> Result<(SExpr, BindContext)> {
        self.check_table_name_and_condition(
            &left_context.columns,
            &right_context.columns,
            &join_op,
            &join_condition,
        )?;

        let mut left_column_bindings = left_context.columns.clone();
        let mut right_column_bindings = right_context.columns.clone();
        self.wrap_nullable_column_bindings(
            &join_op,
            &mut left_column_bindings,
            &mut right_column_bindings,
        );

        let mut bind_context = bind_context.replace();
        bind_context
            .null_padded_tables
            .extend(left_context.null_padded_tables.iter().copied());
        bind_context
            .null_padded_tables
            .extend(right_context.null_padded_tables.iter().copied());

        let join_conditions = self.generate_join_condition(
            &mut bind_context,
            &join_op,
            &join_condition,
            &left_column_bindings,
            &right_column_bindings,
        )?;

        let join_type = join_type(&join_op);
        let (s_expr, replacements) = self.bind_join_with_type(
            join_type,
            join_conditions,
            (left_child, &mut left_context),
            (right_child, &mut right_context),
            vec![],
            None,
        )?;
        let mut bind_context =
            join_bind_context(join_type, bind_context, left_context.clone(), right_context);
        replacements.apply(&mut bind_context);
        Ok((s_expr, bind_context))
    }

    // Replace not nullable columns with derived nullable columns
    #[allow(clippy::too_many_arguments)]
    fn replace_column_bindings(
        &mut self,
        join_op: &JoinOperator,
        left_derived_scalars: &mut Vec<ScalarItem>,
        left_column_bindings: &mut Vec<ColumnBinding>,
        left_local_tables: std::ops::Range<crate::IndexType>,
        right_derived_scalars: &mut Vec<ScalarItem>,
        right_column_bindings: &mut Vec<ColumnBinding>,
        right_local_tables: std::ops::Range<crate::IndexType>,
    ) {
        match join_op {
            JoinOperator::LeftOuter => {
                self.replace_column_binding(
                    right_derived_scalars,
                    right_column_bindings,
                    right_local_tables,
                );
            }
            JoinOperator::RightOuter => {
                self.replace_column_binding(
                    left_derived_scalars,
                    left_column_bindings,
                    left_local_tables,
                );
            }
            JoinOperator::FullOuter => {
                self.replace_column_binding(
                    left_derived_scalars,
                    left_column_bindings,
                    left_local_tables,
                );
                self.replace_column_binding(
                    right_derived_scalars,
                    right_column_bindings,
                    right_local_tables,
                );
            }
            _ => {}
        }
    }

    fn replace_column_binding(
        &mut self,
        derived_scalars: &mut Vec<ScalarItem>,
        column_bindings: &mut Vec<ColumnBinding>,
        local_tables: std::ops::Range<crate::IndexType>,
    ) {
        for column in column_bindings {
            if column.data_type.is_nullable_or_null() {
                continue;
            }
            // If the column is not nullable, generate a new column wrap nullable.
            let target_type = column.data_type.wrap_nullable();
            let old_index = column.index;
            let new_index = self
                .metadata
                .write()
                .add_derived_column(column.column_name.clone(), target_type.clone());
            // Only link back to the underlying base column when the table belongs to this
            // join arm rather than being projected from an outer/left scope via LATERAL.
            if column
                .table_index
                .is_some_and(|table_index| local_tables.contains(&table_index))
            {
                self.metadata
                    .write()
                    .record_derived_base_column(new_index, old_index);
            }
            let old_scalar = ScalarExpr::BoundColumnRef(BoundColumnRef {
                span: None,
                column: column.clone(),
            });
            let new_scalar = wrap_nullable(old_scalar, &column.data_type);
            derived_scalars.push(ScalarItem {
                scalar: new_scalar,
                index: new_index,
            });

            column.index = new_index;
            column.data_type = Box::new(target_type);
        }
    }

    /// A lateral subquery may project an outer column directly, e.g. `lateral (select o.k)`,
    /// and its output binding then reuses the outer column's index. If the column is already
    /// nullable, `replace_column_binding` keeps the index, so the left and right bindings share
    /// it and NULL-extending the right side would also change the left column. Give such right
    /// bindings their own derived column so the two sides never share an index.
    fn separate_lateral_outer_columns(
        &mut self,
        left_column_bindings: &[ColumnBinding],
        right_derived_scalars: &mut Vec<ScalarItem>,
        right_column_bindings: &mut [ColumnBinding],
    ) {
        let left_indexes = left_column_bindings
            .iter()
            .map(|column| column.index)
            .collect::<HashSet<_>>();
        for column in right_column_bindings.iter_mut() {
            if !left_indexes.contains(&column.index) {
                continue;
            }
            let new_index = self
                .metadata
                .write()
                .add_derived_column(column.column_name.clone(), *column.data_type.clone());
            right_derived_scalars.push(ScalarItem {
                scalar: ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: column.clone(),
                }),
                index: new_index,
            });
            column.index = new_index;
        }
    }

    // Wrap nullable types for not nullable columns.
    fn wrap_nullable_column_bindings(
        &self,
        join_op: &JoinOperator,
        left_column_bindings: &mut Vec<ColumnBinding>,
        right_column_bindings: &mut Vec<ColumnBinding>,
    ) {
        match join_op {
            JoinOperator::LeftOuter | JoinOperator::FullOuter => {
                for column in right_column_bindings {
                    if !column.data_type.is_nullable_or_null() {
                        column.data_type = Box::new(column.data_type.wrap_nullable());
                    }
                }
            }
            _ => {}
        }
        match join_op {
            JoinOperator::RightOuter | JoinOperator::FullOuter => {
                for column in left_column_bindings {
                    if !column.data_type.is_nullable_or_null() {
                        column.data_type = Box::new(column.data_type.wrap_nullable());
                    }
                }
            }
            _ => {}
        }
    }

    fn generate_join_condition(
        &self,
        bind_context: &mut BindContext,
        join_op: &JoinOperator,
        join_condition: &JoinCondition,
        left_column_bindings: &[ColumnBinding],
        right_column_bindings: &[ColumnBinding],
    ) -> Result<JoinConditions> {
        let mut left_join_conditions: Vec<ScalarExpr> = vec![];
        let mut right_join_conditions: Vec<ScalarExpr> = vec![];
        let mut non_equi_conditions: Vec<ScalarExpr> = vec![];
        let mut other_conditions: Vec<ScalarExpr> = vec![];
        let mut join_condition_resolver = JoinConditionResolver::new(
            self.ctx.clone(),
            &self.name_resolution_ctx,
            self.metadata.clone(),
            join_op.clone(),
            left_column_bindings,
            right_column_bindings,
            bind_context,
            join_condition,
        );

        join_condition_resolver.resolve(
            &mut left_join_conditions,
            &mut right_join_conditions,
            &mut non_equi_conditions,
            &mut other_conditions,
            join_op,
        )?;

        Ok(JoinConditions {
            left_conditions: left_join_conditions,
            right_conditions: right_join_conditions,
            non_equi_conditions,
            other_conditions,
        })
    }

    pub(crate) fn bind_join_with_type(
        &mut self,
        mut join_type: JoinType,
        JoinConditions {
            mut left_conditions,
            mut right_conditions,
            mut non_equi_conditions,
            other_conditions,
        }: JoinConditions,
        (mut left_child, _): (SExpr, &mut BindContext),
        (mut right_child, right_context): (SExpr, &mut BindContext),
        mut is_null_equal: Vec<usize>,
        build_side_cache_info: Option<HashJoinBuildCacheInfo>,
    ) -> Result<(SExpr, RightColumnReplacements)> {
        match join_type {
            JoinType::Cross if !left_conditions.is_empty() || !right_conditions.is_empty() => {
                return Err(ErrorCode::SemanticError(
                    "Join conditions should be empty in cross join",
                ));
            }
            JoinType::Asof | JoinType::LeftAsof | JoinType::RightAsof | JoinType::FullAsof
                if non_equi_conditions.is_empty() =>
            {
                return Err(ErrorCode::SemanticError("Missing inequality condition!"));
            }
            _ => (),
        }

        let mut other_condition_columns = ColumnSet::new();
        for predicate in other_conditions.iter() {
            predicate.collect_used_columns(&mut other_condition_columns);
        }

        self.push_down_other_conditions(
            &join_type,
            &mut left_child,
            &mut right_child,
            other_conditions,
            &mut non_equi_conditions,
        )?;

        let right_prop = RelExpr::with_s_expr(&right_child).derive_relational_prop()?;
        if !right_prop.outer_columns.is_empty()
            && is_null_equal.is_empty()
            && build_side_cache_info.is_none()
            && self.expression_scan_context.used_cache_indexes.is_empty()
            && let Some(bound) = self.try_bind_lateral_scalar_aggregate(
                join_type,
                &left_child,
                &right_child,
                right_context,
                (&left_conditions, &right_conditions),
                &non_equi_conditions,
            )?
        {
            if !other_condition_columns.is_empty() {
                self.metadata
                    .write()
                    .add_non_lazy_columns(other_condition_columns);
            }
            return Ok(bound);
        }

        let mut is_lateral = false;
        if !right_prop.outer_columns.is_empty() {
            // If there are outer columns in right child, then the join is a correlated lateral join
            let opt_ctx = OptimizerContext::new(
                self.ctx.clone(),
                self.metadata.clone(),
                self.ctx.get_function_context()?,
            );
            let mut decorrelator = SubqueryDecorrelatorOptimizer::new(opt_ctx, Some(self.clone()));
            let (flatten_plan, derived_columns) = decorrelator.flatten_plan(
                &left_child,
                &right_child,
                &right_prop.outer_columns,
                &mut FlattenInfo {
                    from_count_func: false,
                },
                false,
            )?;
            right_child = flatten_plan;
            let original_num_conditions = left_conditions.len();
            decorrelator.add_equi_conditions(
                None,
                &right_prop.outer_columns,
                &derived_columns,
                &mut right_conditions,
                &mut left_conditions,
            )?;
            // These conditions reconnect the flattened lateral subquery to the outer row. They
            // are internal correlation keys rather than user-written equality predicates, so
            // NULL correlation groups must match each other.
            if build_side_cache_info.is_some() {
                is_null_equal.extend(original_num_conditions..left_conditions.len());
            } else {
                is_null_equal.extend(
                    SubqueryDecorrelatorOptimizer::nullable_condition_indexes(
                        &left_conditions[original_num_conditions..],
                        &right_conditions[original_num_conditions..],
                    )
                    .into_iter()
                    .map(|index| index + original_num_conditions),
                );
            }
            if join_type == JoinType::Cross {
                join_type = JoinType::Inner;
            }
            is_lateral = true;
        }

        let (left_child, right_child, join_type, left_conditions, right_conditions) =
            // If there are cache indexes used in the expression scan context, we swap the left and right child
            // to make left child as the build side.
            if !self.expression_scan_context.used_cache_indexes.is_empty() {
                (
                    right_child,
                    left_child,
                    join_type.opposite(),
                    right_conditions,
                    left_conditions,
                )
            } else {
                (
                    left_child,
                    right_child,
                    join_type,
                    left_conditions,
                    right_conditions,
                )
            };
        let mut join_condition_columns = ColumnSet::new();
        for predicate in left_conditions.iter() {
            predicate.collect_used_columns(&mut join_condition_columns);
        }
        for predicate in right_conditions.iter() {
            predicate.collect_used_columns(&mut join_condition_columns);
        }
        for predicate in non_equi_conditions.iter() {
            predicate.collect_used_columns(&mut join_condition_columns);
        }
        join_condition_columns.extend(other_condition_columns);
        if !join_condition_columns.is_empty() {
            self.metadata
                .write()
                .add_non_lazy_columns(join_condition_columns);
        }

        let logical_join = Join {
            equi_conditions: JoinEquiCondition::new_conditions(
                left_conditions,
                right_conditions,
                is_null_equal,
            ),
            non_equi_conditions,
            join_type,
            marker_index: None,
            from_correlated_subquery: false,
            mark_nulls_from_key: false,
            is_lateral,
            single_to_inner: None,
            build_side_cache_info,
            spatial_join: None,
            runtime_filters: vec![],
        };

        let s_expr = if logical_join.join_type.is_asof_join() {
            self.rewrite_asof(logical_join, left_child, (right_child, right_context))?
        } else {
            SExpr::create_binary(
                Arc::new(logical_join.into()),
                Arc::new(left_child),
                Arc::new(right_child),
            )
        };
        Ok((s_expr, RightColumnReplacements::default()))
    }

    fn push_down_other_conditions(
        &self,
        join_type: &JoinType,
        left_child: &mut SExpr,
        right_child: &mut SExpr,
        other_conditions: Vec<ScalarExpr>,
        non_equi_conditions: &mut Vec<ScalarExpr>,
    ) -> Result<()> {
        if other_conditions.is_empty() {
            return Ok(());
        }
        let left_prop = RelExpr::with_s_expr(left_child).derive_relational_prop()?;
        let right_prop = RelExpr::with_s_expr(right_child).derive_relational_prop()?;

        let mut left_push_down = vec![];
        let mut right_push_down = vec![];
        let mut need_push_down = false;

        for predicate in other_conditions.iter() {
            let pred = JoinPredicate::new(predicate, &left_prop, &right_prop);
            match pred {
                JoinPredicate::ALL(_) => match join_type {
                    JoinType::Cross
                    | JoinType::Inner
                    | JoinType::Asof
                    | JoinType::LeftAsof
                    | JoinType::RightAsof
                    | JoinType::InnerAny
                    | JoinType::LeftAny
                    | JoinType::RightAny
                    | JoinType::LeftSemi
                    | JoinType::LeftAnti
                    | JoinType::RightSemi
                    | JoinType::RightAnti => {
                        need_push_down = true;
                        left_push_down.push(predicate.clone());
                        right_push_down.push(predicate.clone());
                    }
                    JoinType::Left | JoinType::LeftSingle | JoinType::RightMark => {
                        need_push_down = true;
                        right_push_down.push(predicate.clone());
                    }
                    JoinType::Right | JoinType::RightSingle | JoinType::LeftMark => {
                        need_push_down = true;
                        left_push_down.push(predicate.clone());
                    }
                    JoinType::Full | JoinType::FullAsof => {
                        non_equi_conditions.push(predicate.clone())
                    }
                },
                JoinPredicate::Left(_) => {
                    need_push_down = true;
                    left_push_down.push(predicate.clone());
                }
                JoinPredicate::Right(_) => {
                    need_push_down = true;
                    right_push_down.push(predicate.clone());
                }
                _ => {
                    non_equi_conditions.push(predicate.clone());
                }
            }
        }

        if !need_push_down {
            return Ok(());
        }

        if !left_push_down.is_empty() {
            *left_child = SExpr::create_unary(
                Arc::new(
                    Filter {
                        predicates: left_push_down,
                    }
                    .into(),
                ),
                Arc::new(left_child.clone()),
            );
        }

        if !right_push_down.is_empty() {
            *right_child = SExpr::create_unary(
                Arc::new(
                    Filter {
                        predicates: right_push_down,
                    }
                    .into(),
                ),
                Arc::new(right_child.clone()),
            );
        }

        Ok(())
    }

    fn check_table_name_and_condition(
        &self,
        left_column_bindings: &[ColumnBinding],
        right_column_bindings: &[ColumnBinding],
        join_op: &JoinOperator,
        join_condition: &JoinCondition,
    ) -> Result<()> {
        check_duplicate_join_tables(left_column_bindings, right_column_bindings)?;

        check_join_condition(join_op, join_condition)
    }
}

fn check_join_condition(join_op: &JoinOperator, join_condition: &JoinCondition) -> Result<()> {
    match join_op {
        JoinOperator::LeftOuter | JoinOperator::RightOuter | JoinOperator::FullOuter
            if join_condition == &JoinCondition::None =>
        {
            return Err(ErrorCode::SemanticError(
                "outer join should contain join conditions".to_string(),
            ));
        }
        JoinOperator::CrossJoin if join_condition != &JoinCondition::None => {
            return Err(ErrorCode::SemanticError(
                "cross join should not contain join conditions".to_string(),
            ));
        }
        JoinOperator::Asof
        | JoinOperator::LeftAsof
        | JoinOperator::RightAsof
        | JoinOperator::FullAsof
            if join_condition == &JoinCondition::None =>
        {
            return Err(ErrorCode::SemanticError(
                "asof join should contain join conditions".to_string(),
            ));
        }
        _ => (),
    };

    Ok(())
}

// add left and right columns to bind context
fn bind_join_columns(
    left_column_bindings: &[ColumnBinding],
    right_column_bindings: &[ColumnBinding],
    bind_context: &mut BindContext,
) {
    for column in left_column_bindings {
        bind_context.add_column_binding(column.clone());
    }
    for column in right_column_bindings {
        bind_context.add_column_binding(column.clone());
    }
}

pub fn check_duplicate_join_tables(
    left_column_bindings: &[ColumnBinding],
    right_column_bindings: &[ColumnBinding],
) -> Result<()> {
    let left_table_name = if left_column_bindings.is_empty() {
        None
    } else {
        left_column_bindings[0].table_name.as_ref()
    };

    let right_table_name = if right_column_bindings.is_empty() {
        None
    } else {
        right_column_bindings[0].table_name.as_ref()
    };

    if let Some(left) = left_table_name {
        if let Some(right) = right_table_name {
            if left.eq(right) {
                return Err(ErrorCode::SemanticError(format!(
                    "Duplicated table name {} in the same FROM clause",
                    left
                )));
            }
        }
    }
    Ok(())
}

struct JoinConditionResolver<'a> {
    ctx: Arc<dyn TableContext>,
    name_resolution_ctx: &'a NameResolutionContext,
    metadata: MetadataRef,
    join_op: JoinOperator,
    left_column_bindings: &'a [ColumnBinding],
    right_column_bindings: &'a [ColumnBinding],
    join_context: &'a mut BindContext,
    join_condition: &'a JoinCondition,
}

impl<'a> JoinConditionResolver<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ctx: Arc<dyn TableContext>,
        name_resolution_ctx: &'a NameResolutionContext,
        metadata: MetadataRef,
        join_op: JoinOperator,
        left_column_bindings: &'a [ColumnBinding],
        right_column_bindings: &'a [ColumnBinding],
        join_context: &'a mut BindContext,
        join_condition: &'a JoinCondition,
    ) -> Self {
        Self {
            ctx,
            name_resolution_ctx,
            metadata,
            join_op,
            left_column_bindings,
            right_column_bindings,
            join_context,
            join_condition,
        }
    }

    pub fn resolve(
        &mut self,
        left_join_conditions: &mut Vec<ScalarExpr>,
        right_join_conditions: &mut Vec<ScalarExpr>,
        non_equi_conditions: &mut Vec<ScalarExpr>,
        other_join_conditions: &mut Vec<ScalarExpr>,
        join_op: &JoinOperator,
    ) -> Result<()> {
        match &self.join_condition {
            JoinCondition::On(cond) => {
                self.resolve_on(
                    cond,
                    left_join_conditions,
                    right_join_conditions,
                    non_equi_conditions,
                    other_join_conditions,
                )?;
            }
            JoinCondition::Using(identifiers) => {
                let using_columns = identifiers
                    .iter()
                    .map(|ident| {
                        (
                            ident.span,
                            normalize_identifier(ident, self.name_resolution_ctx).name,
                        )
                    })
                    .collect();
                self.resolve_using(
                    using_columns,
                    left_join_conditions,
                    right_join_conditions,
                    non_equi_conditions,
                    join_op,
                )?;
            }
            JoinCondition::Natural => {
                // NATURAL is a shorthand form of USING: it forms a USING list consisting of all column names that appear in both input tables
                // As with USING, these columns appear only once in the output table
                // Todo(xudong963) If there are no common column names, NATURAL JOIN behaves like JOIN ... ON TRUE, producing a cross-product join.
                let mut using_columns = vec![];
                // Find common columns in both input tables
                self.find_using_columns(&mut using_columns)?;
                self.resolve_using(
                    using_columns,
                    left_join_conditions,
                    right_join_conditions,
                    non_equi_conditions,
                    join_op,
                )?
            }
            JoinCondition::None => {
                bind_join_columns(
                    self.left_column_bindings,
                    self.right_column_bindings,
                    self.join_context,
                );
            }
        }

        self.check_join_allowed_scalar_expr(left_join_conditions)?;
        self.check_join_allowed_scalar_expr(right_join_conditions)?;
        self.check_join_allowed_scalar_expr(non_equi_conditions)?;
        self.check_join_allowed_scalar_expr(other_join_conditions)?;

        Ok(())
    }

    fn check_join_allowed_scalar_expr(&mut self, scalars: &Vec<ScalarExpr>) -> Result<()> {
        reject_grouping_functions(scalars.iter(), "Join condition")?;

        let f = |scalar: &ScalarExpr| {
            matches!(
                scalar,
                ScalarExpr::AggregateFunction(_)
                    | ScalarExpr::WindowFunction(_)
                    | ScalarExpr::AsyncFunctionCall(_)
            )
        };
        for scalar in scalars {
            let mut any = Any::new(&f);
            any.visit(scalar)?;
            if any.result() {
                return Err(ErrorCode::SemanticError(
                    "Join condition can't contain aggregate or window functions".to_string(),
                )
                .set_span(scalar.span()));
            }
        }
        Ok(())
    }

    fn resolve_on(
        &mut self,
        condition: &Expr,
        left_join_conditions: &mut Vec<ScalarExpr>,
        right_join_conditions: &mut Vec<ScalarExpr>,
        non_equi_conditions: &mut Vec<ScalarExpr>,
        other_join_conditions: &mut Vec<ScalarExpr>,
    ) -> Result<()> {
        let conjunctions = split_conjunctions_expr(condition);
        for expr in conjunctions.iter() {
            self.resolve_predicate(
                expr,
                left_join_conditions,
                right_join_conditions,
                non_equi_conditions,
                other_join_conditions,
            )?;
        }
        bind_join_columns(
            self.left_column_bindings,
            self.right_column_bindings,
            self.join_context,
        );
        Ok(())
    }

    fn resolve_predicate(
        &mut self,
        predicate: &Expr,
        left_join_conditions: &mut Vec<ScalarExpr>,
        right_join_conditions: &mut Vec<ScalarExpr>,
        non_equi_conditions: &mut Vec<ScalarExpr>,
        other_join_conditions: &mut Vec<ScalarExpr>,
    ) -> Result<()> {
        let mut join_context = (*self.join_context).clone();
        bind_join_columns(
            self.left_column_bindings,
            self.right_column_bindings,
            &mut join_context,
        );
        let mut added = if let Some((left, right)) = split_equivalent_predicate_expr(predicate) {
            let (left_scalar, right_scalar) = {
                let mut scalar_binder = ScalarBinder::new(
                    &mut join_context,
                    self.ctx.clone(),
                    self.name_resolution_ctx,
                    self.metadata.clone(),
                    &[],
                );
                let (left_scalar, _) = scalar_binder.bind(&left)?;
                let (right_scalar, _) = scalar_binder.bind(&right)?;
                (left_scalar, right_scalar)
            };
            self.add_equi_conditions(
                &join_context,
                left_scalar,
                right_scalar,
                left_join_conditions,
                right_join_conditions,
            )?
        } else {
            false
        };
        if !added {
            added = self.add_other_conditions(predicate, other_join_conditions)?;
            if !added {
                let mut scalar_binder = ScalarBinder::new(
                    &mut join_context,
                    self.ctx.clone(),
                    self.name_resolution_ctx,
                    self.metadata.clone(),
                    &[],
                );
                let (predicate, _) = scalar_binder.bind(predicate)?;
                non_equi_conditions.push(predicate);
            }
        }
        merge_bound_extra_columns(self.join_context, &join_context, true);
        Ok(())
    }

    fn resolve_using(
        &mut self,
        using_columns: Vec<(Span, String)>,
        left_join_conditions: &mut Vec<ScalarExpr>,
        right_join_conditions: &mut Vec<ScalarExpr>,
        non_equi_conditions: &mut Vec<ScalarExpr>,
        join_op: &JoinOperator,
    ) -> Result<()> {
        bind_join_columns(
            self.left_column_bindings,
            self.right_column_bindings,
            self.join_context,
        );
        let left_columns_len = self.left_column_bindings.len();
        let asof_range_column = if matches!(
            join_op,
            JoinOperator::Asof
                | JoinOperator::LeftAsof
                | JoinOperator::RightAsof
                | JoinOperator::FullAsof
        ) {
            using_columns.len().checked_sub(1)
        } else {
            None
        };
        for (index, (span, join_key)) in using_columns.iter().enumerate() {
            let join_key_name = join_key.as_str();
            let left_scalar = if let Some(col_binding) = self.join_context.columns
                [0..left_columns_len]
                .iter()
                .find(|col_binding| col_binding.column_name == join_key_name)
            {
                ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: *span,
                    column: col_binding.clone(),
                })
            } else {
                return Err(ErrorCode::SemanticError(format!(
                    "column {} specified in USING clause does not exist in left table",
                    join_key_name
                ))
                .set_span(*span));
            };

            let right_scalar = if let Some(col_binding) = self.join_context.columns
                [left_columns_len..]
                .iter()
                .find(|col_binding| col_binding.column_name == join_key_name)
            {
                ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: *span,
                    column: col_binding.clone(),
                })
            } else {
                return Err(ErrorCode::SemanticError(format!(
                    "column {} specified in USING clause does not exist in right table",
                    join_key_name
                ))
                .set_span(*span));
            };
            let idx =
                !matches!(join_op, JoinOperator::RightOuter | JoinOperator::RightAsof) as usize;
            if let Some(col_binding) = self
                .join_context
                .columns
                .iter_mut()
                .filter(|col_binding| {
                    col_binding.column_name == join_key_name
                        && col_binding.visibility != Visibility::UnqualifiedWildcardInVisible
                })
                .nth(idx)
            {
                // Make the duplicate USING column invisible in unqualified wildcard.
                col_binding.visibility = Visibility::UnqualifiedWildcardInVisible;
            }

            if Some(index) == asof_range_column {
                non_equi_conditions.push(ScalarExpr::FunctionCall(FunctionCall::new(
                    *span,
                    ASOF_USING_RANGE_FUNC.to_string(),
                    vec![],
                    vec![left_scalar, right_scalar],
                )?));
            } else if !self.add_equi_conditions(
                self.join_context,
                left_scalar.clone(),
                right_scalar.clone(),
                left_join_conditions,
                right_join_conditions,
            )? {
                non_equi_conditions.push(ScalarExpr::FunctionCall(FunctionCall::new(
                    *span,
                    "eq".to_string(),
                    vec![],
                    vec![left_scalar, right_scalar],
                )?));
            }
        }
        Ok(())
    }

    fn add_equi_conditions(
        &self,
        join_context: &BindContext,
        left: ScalarExpr,
        right: ScalarExpr,
        left_join_conditions: &mut Vec<ScalarExpr>,
        right_join_conditions: &mut Vec<ScalarExpr>,
    ) -> Result<bool> {
        let left_used_columns = left.used_columns();
        let right_used_columns = right.used_columns();
        let (left_columns, right_columns) = self.left_right_columns(join_context)?;
        if !left_used_columns.is_empty() && !right_used_columns.is_empty() {
            let pair = if left_used_columns.is_subset(&left_columns)
                && right_used_columns.is_subset(&right_columns)
            {
                Some((left, right))
            } else if left_used_columns.is_subset(&right_columns)
                && right_used_columns.is_subset(&left_columns)
            {
                Some((right, left))
            } else {
                None
            };
            if let Some((probe, build)) = pair {
                let (probe, build) = coerce_auto_try_cast_equi_operands(probe, build);
                left_join_conditions.push(probe);
                right_join_conditions.push(build);
                return Ok(true);
            }
        }

        Ok(false)
    }

    fn add_other_conditions(
        &mut self,
        predicate: &Expr,
        other_join_conditions: &mut Vec<ScalarExpr>,
    ) -> Result<bool> {
        let mut join_context = (*self.join_context).clone();
        bind_join_columns(
            self.left_column_bindings,
            self.right_column_bindings,
            &mut join_context,
        );
        let predicate = {
            let mut scalar_binder = ScalarBinder::new(
                &mut join_context,
                self.ctx.clone(),
                self.name_resolution_ctx,
                self.metadata.clone(),
                &[],
            );
            scalar_binder.bind(predicate)?.0
        };
        let predicate_used_columns = predicate.used_columns();
        let (left_columns, right_columns) = self.left_right_columns(&join_context)?;
        let matched = match self.join_op {
            JoinOperator::LeftOuter => predicate_used_columns.is_subset(&right_columns),
            JoinOperator::RightOuter => predicate_used_columns.is_subset(&left_columns),
            JoinOperator::Inner => {
                predicate_used_columns.is_subset(&left_columns)
                    || predicate_used_columns.is_subset(&right_columns)
            }
            _ => false,
        };
        if matched {
            merge_bound_extra_columns(self.join_context, &join_context, true);
            other_join_conditions.push(predicate);
            return Ok(true);
        }
        Ok(false)
    }

    fn left_right_columns(&self, join_context: &BindContext) -> Result<(ColumnSet, ColumnSet)> {
        let mut left_tables = HashSet::new();
        let mut left_columns: ColumnSet =
            self.left_column_bindings
                .iter()
                .fold(ColumnSet::new(), |mut acc, v| {
                    acc.insert(v.index);
                    if let Some(t) = v.table_index {
                        left_tables.insert(t);
                    }
                    acc
                });
        let mut right_tables = HashSet::new();
        let mut right_columns: ColumnSet =
            self.right_column_bindings
                .iter()
                .fold(ColumnSet::new(), |mut acc, v| {
                    acc.insert(v.index);
                    if let Some(t) = v.table_index {
                        right_tables.insert(t);
                    }
                    acc
                });
        for ((table_index, _), &column_index) in &join_context.bound_internal_columns {
            if left_tables.contains(table_index) && !right_tables.contains(table_index) {
                left_columns.insert(column_index);
            } else if right_tables.contains(table_index) && !left_tables.contains(table_index) {
                right_columns.insert(column_index);
            }
        }
        for (virtual_name, &(_, column_index)) in &join_context.bound_virtual_columns {
            let table_index = &virtual_name.table_index;
            if left_tables.contains(table_index) && !right_tables.contains(table_index) {
                left_columns.insert(column_index);
            } else if right_tables.contains(table_index) && !left_tables.contains(table_index) {
                right_columns.insert(column_index);
            }
        }
        Ok((left_columns, right_columns))
    }

    fn find_using_columns(&self, using_columns: &mut Vec<(Span, String)>) -> Result<()> {
        for left_column in self.left_column_bindings {
            for right_column in self.right_column_bindings {
                if left_column.column_name == right_column.column_name {
                    using_columns.push((None, left_column.column_name.clone()));
                }
            }
        }
        Ok(())
    }
}

fn join_type(join_type: &JoinOperator) -> JoinType {
    match join_type {
        JoinOperator::CrossJoin => JoinType::Cross,
        JoinOperator::Inner => JoinType::Inner,
        JoinOperator::LeftOuter => JoinType::Left,
        JoinOperator::RightOuter => JoinType::Right,
        JoinOperator::FullOuter => JoinType::Full,
        JoinOperator::LeftSemi => JoinType::LeftSemi,
        JoinOperator::RightSemi => JoinType::RightSemi,
        JoinOperator::LeftAnti => JoinType::LeftAnti,
        JoinOperator::RightAnti => JoinType::RightAnti,
        JoinOperator::Asof => JoinType::Asof,
        JoinOperator::LeftAsof => JoinType::LeftAsof,
        JoinOperator::RightAsof => JoinType::RightAsof,
        JoinOperator::FullAsof => JoinType::FullAsof,
        JoinOperator::LeftAny => JoinType::LeftAny,
        JoinOperator::RightAny => JoinType::RightAny,
        JoinOperator::InnerAny => JoinType::InnerAny,
    }
}

/// Right side column bindings replaced by `bind_join_with_type`.
///
/// A LEFT lateral join over a scalar aggregate NULL-extends its right side columns into new
/// columns (see `try_bind_lateral_scalar_aggregate`). Bind contexts built from the right side
/// bindings before the call, such as the join output context, must apply the replacements.
/// Replacements are matched by column index, which is only safe because the right side
/// columns of a LEFT lateral join never share an index with a left column: `bind_join`
/// separates them (see `separate_lateral_outer_columns`), and the rewrite bails out otherwise.
#[must_use]
#[derive(Default)]
pub(crate) struct RightColumnReplacements(pub(crate) Vec<(Symbol, ColumnBinding)>);

impl RightColumnReplacements {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn apply(&self, bind_context: &mut BindContext) {
        for (old_index, column) in self.0.iter() {
            for binding in bind_context.columns.iter_mut() {
                if binding.index == *old_index {
                    binding.index = column.index;
                    binding.data_type = column.data_type.clone();
                }
            }
        }
    }
}

fn coerce_auto_try_cast_equi_operands(
    left: ScalarExpr,
    right: ScalarExpr,
) -> (ScalarExpr, ScalarExpr) {
    let Some(key_type) = JoinKeyType::equality(&left.data_type(), &right.data_type()) else {
        return (left, right);
    };
    let compare_type = key_type.compare_type();
    let coerce = |expr: ScalarExpr| {
        if is_auto_try_cast(&expr.data_type(), compare_type) {
            ScalarExpr::CastExpr(CastExpr {
                span: expr.span(),
                is_try: true,
                argument: Box::new(expr),
                target_type: Box::new(compare_type.clone()),
            })
        } else {
            expr
        }
    };
    (coerce(left), coerce(right))
}

fn collect_context_tables(ctx: &BindContext, out: &mut HashSet<crate::IndexType>) {
    out.extend(ctx.null_padded_tables.iter().copied());
    for col in &ctx.columns {
        if let Some(table_index) = col.table_index {
            out.insert(table_index);
        }
    }
}

fn merge_bound_extra_columns(
    dst: &mut BindContext,
    src: &BindContext,
    push_virtual_bindings: bool,
) {
    for (&key, &column_index) in &src.bound_internal_columns {
        dst.bound_internal_columns
            .entry(key)
            .or_insert(column_index);
    }
    for (virtual_name, &(column_id, column_index)) in &src.bound_virtual_columns {
        dst.bound_virtual_columns
            .entry(virtual_name.clone())
            .or_insert((column_id, column_index));
        if push_virtual_bindings
            && !dst
                .columns
                .iter()
                .any(|binding| binding.index == column_index)
            && let Some(binding) = src
                .columns
                .iter()
                .find(|binding| binding.index == column_index)
        {
            dst.columns.push(binding.clone());
        }
    }
}

fn join_bind_context(
    join_type: JoinType,
    mut bind_context: BindContext,
    left_context: BindContext,
    right_context: BindContext,
) -> BindContext {
    match join_type {
        JoinType::LeftSemi | JoinType::LeftAnti => {
            let mut out = left_context;
            merge_bound_extra_columns(&mut out, &right_context, false);
            merge_bound_extra_columns(&mut out, &bind_context, false);
            out
        }
        JoinType::RightSemi | JoinType::RightAnti => {
            let mut out = right_context;
            merge_bound_extra_columns(&mut out, &left_context, false);
            merge_bound_extra_columns(&mut out, &bind_context, false);
            out
        }
        _ => {
            merge_bound_extra_columns(&mut bind_context, &left_context, true);
            merge_bound_extra_columns(&mut bind_context, &right_context, true);
            bind_context
                .null_padded_tables
                .extend(left_context.null_padded_tables.iter().copied());
            bind_context
                .null_padded_tables
                .extend(right_context.null_padded_tables.iter().copied());
            if matches!(
                join_type,
                JoinType::Left
                    | JoinType::LeftAsof
                    | JoinType::LeftAny
                    | JoinType::LeftSingle
                    | JoinType::RightMark
                    | JoinType::Full
                    | JoinType::FullAsof
            ) {
                collect_context_tables(&right_context, &mut bind_context.null_padded_tables);
            }
            if matches!(
                join_type,
                JoinType::Right
                    | JoinType::RightAsof
                    | JoinType::RightAny
                    | JoinType::RightSingle
                    | JoinType::LeftMark
                    | JoinType::Full
                    | JoinType::FullAsof
            ) {
                collect_context_tables(&left_context, &mut bind_context.null_padded_tables);
            }
            bind_context
        }
    }
}
