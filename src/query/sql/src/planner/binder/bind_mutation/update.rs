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

use std::collections::BTreeSet;
use std::sync::Arc;

use databend_common_ast::ast::MatchOperation;
use databend_common_ast::ast::MatchedClause;
use databend_common_ast::ast::MutationUpdateExpr;
use databend_common_ast::ast::TableRef;
use databend_common_ast::ast::TableReference;
use databend_common_ast::ast::UpdateStmt;
use databend_common_exception::Result;

use crate::BindContext;
use crate::ColumnBinding;
use crate::ColumnBindingBuilder;
use crate::ScalarExpr;
use crate::Symbol;
use crate::Visibility;
use crate::binder::Binder;
use crate::binder::aggregate::AggregateRewriter;
use crate::binder::bind_mutation::bind::Mutation;
use crate::binder::bind_mutation::bind::MutationStrategy;
use crate::binder::bind_mutation::mutation_expression::MutationExpression;
use crate::binder::util::TableIdentifier;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::SExpr;
use crate::plans::AggregateFunction;
use crate::plans::BoundColumnRef;
use crate::plans::DedupMode;
use crate::plans::EvalScalar;
use crate::plans::Plan;
use crate::plans::RelOp;
use crate::plans::RelOperator;
use crate::plans::ScalarItem;

impl Binder {
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_update(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &UpdateStmt,
    ) -> Result<Plan> {
        let UpdateStmt {
            catalog,
            database,
            table,
            table_alias,
            update_list,
            from,
            selection,
            with,
            ..
        } = stmt;

        self.init_cte(bind_context, with)?;

        let target_table_identifier =
            TableIdentifier::new(self, catalog, database, table, table_alias);

        let target_table_reference = TableReference::Table {
            span: None,
            table: TableRef {
                catalog: catalog.clone(),
                database: database.clone(),
                table: table.clone(),
            },
            alias: table_alias.clone(),
            temporal: None,
            with_options: None,
            pivot: None,
            unpivot: None,
            sample: None,
        };

        let update_exprs = update_list
            .iter()
            .map(|update_expr| MutationUpdateExpr {
                table: None,
                name: update_expr.name.clone(),
                expr: update_expr.expr.clone(),
            })
            .collect::<Vec<_>>();
        let matched_clause = MatchedClause {
            selection: None,
            operation: MatchOperation::Update {
                update_list: update_exprs,
                is_star: false,
            },
        };

        let from = from.as_ref().map(|from| from.transform_table_reference());
        let mutation = Mutation {
            target_table_identifier,
            expression: MutationExpression::Update {
                target: target_table_reference,
                filter: selection.clone(),
                from,
            },
            strategy: MutationStrategy::MatchedOnly,
            matched_clauses: vec![matched_clause],
            unmatched_clauses: vec![],
            expected_ttl: None,
        };

        let plan = self.bind_mutation(bind_context, mutation).await?;

        let in_place = matches!(
            Self::nondeterministic_update_input(&plan)?,
            Some((mutation, _)) if mutation.in_place.is_some()
        );
        let settings = self.ctx.get_settings();
        match (settings.get_error_on_nondeterministic_update()?, in_place) {
            (true, _) => Ok(plan),
            (false, true) => Self::dedup_in_place_update(plan),
            (false, false) => self.rewrite_nondeterministic_update(plan),
        }
    }

    /// The input of a mutation whose duplicate matches `rewrite_nondeterministic_update`
    /// aggregates, or `None`.
    fn nondeterministic_update_input(
        plan: &Plan,
    ) -> Result<Option<(&crate::plans::Mutation, &SExpr)>> {
        let Plan::DataMutation {
            s_expr: deref!(s_expr),
            ..
        } = plan
        else {
            return Ok(None);
        };
        let s_expr = s_expr.logical()?;
        let RelOperator::Mutation(mutation) = s_expr.plan() else {
            return Ok(None);
        };
        let matcher = Matcher::MatchOp {
            op_type: RelOp::Filter,
            children: vec![Matcher::MatchOp {
                op_type: RelOp::Join,
                children: vec![Matcher::Leaf, Matcher::Leaf],
            }],
        };
        if !matcher.matches(s_expr.unary_child()) {
            return Ok(None);
        }
        Ok(Some((mutation, s_expr.unary_child())))
    }

    /// An in-place `UPDATE ... FROM` takes, per target row, the first non-NULL value of each
    /// column `rewrite_nondeterministic_update` takes the `any()` of, instead of aggregating.
    fn dedup_in_place_update(plan: Plan) -> Result<Plan> {
        let Some((mutation, input)) = Self::nondeterministic_update_input(&plan)? else {
            return Ok(plan);
        };
        let mut mutation = mutation.clone();
        let input = Arc::new(input.clone());
        // A target column has one value per target row; it is read from the target block.
        let columns = any_column_bindings(&mutation, &target_field_bindings(&mutation))
            .into_iter()
            .filter(|binding| binding.table_index != Some(mutation.target_table_index))
            .map(|binding| binding.index)
            .collect();
        if let Some(in_place) = &mut mutation.in_place {
            in_place.dedup = DedupMode::AnyPerColumn { columns };
        }
        let Plan::DataMutation {
            schema, metadata, ..
        } = plan
        else {
            unreachable!()
        };
        let s_expr = SExpr::create_unary(Arc::new(mutation.into()), input);
        Ok(Plan::DataMutation {
            s_expr: Box::new(s_expr.into()),
            schema,
            metadata,
        })
    }

    fn rewrite_nondeterministic_update(&mut self, plan: Plan) -> Result<Plan> {
        let Some((mutation, input)) = Self::nondeterministic_update_input(&plan)? else {
            return Ok(plan);
        };
        let mut mutation = mutation.clone();

        let row_id = mutation
            .bind_context
            .columns
            .iter()
            .find(|binding| binding.index == mutation.row_id_index)
            .unwrap()
            .clone();

        let fields_bindings = target_field_bindings(&mutation);
        let any_bindings = any_column_bindings(&mutation, &fields_bindings);

        struct AnyColumn {
            old: Symbol,
            new: Symbol,
            cast: Option<ScalarExpr>,
        }

        let mut any_columns = any_bindings
            .into_iter()
            .map(|binding| {
                let display_name = format!("any({})", binding.index);
                let old = binding.index;
                let mut any_func: ScalarExpr = AggregateFunction {
                    span: None,
                    func_name: "any".to_string(),
                    distinct: false,
                    params: vec![],
                    args: vec![ScalarExpr::BoundColumnRef(BoundColumnRef {
                        span: None,
                        column: binding.clone(),
                    })],
                    return_type: Box::new(binding.data_type.wrap_nullable()),
                    sort_descs: vec![],
                    display_name,
                }
                .into();

                AggregateRewriter::rewrite_expr(
                    &mut mutation.bind_context.aggregate_info,
                    self.metadata.clone(),
                    &mut any_func,
                )
                .unwrap();

                let new = match &any_func {
                    ScalarExpr::BoundColumnRef(column_ref) => column_ref.column.index,
                    _ => unreachable!("aggregate rewriter must replace aggregate with column"),
                };

                let (cast, new) = if !binding.data_type.is_nullable() {
                    let ColumnBinding {
                        column_name,
                        data_type,
                        ..
                    } = binding;

                    let column = ColumnBindingBuilder::new(
                        column_name.clone(),
                        new,
                        data_type.clone(),
                        Visibility::Visible,
                    )
                    .build();
                    let column = ScalarExpr::BoundColumnRef(BoundColumnRef { span: None, column });
                    let cast = column.unify_to_data_type(&data_type);

                    let index = self
                        .metadata
                        .write()
                        .add_derived_column(column_name, *data_type);
                    (Some(cast), index)
                } else {
                    (None, new)
                };

                AnyColumn { old, new, cast }
            })
            .collect::<Vec<_>>();

        let items = any_columns
            .iter_mut()
            .filter_map(|col| {
                col.cast.take().map(|scalar| ScalarItem {
                    scalar,
                    index: col.new,
                })
            })
            .collect();
        let eval_scalar = EvalScalar { items };

        mutation.bind_context.aggregate_info.replace_group_items(
            fields_bindings
                .into_iter()
                .chain(std::iter::once(row_id))
                .map(|column| ScalarItem {
                    index: column.index,
                    scalar: ScalarExpr::BoundColumnRef(BoundColumnRef { span: None, column }),
                })
                .collect(),
        );

        for eval in &mut mutation.matched_evaluators {
            if let Some(expr) = &mut eval.condition {
                for col in &any_columns {
                    expr.replace_column(col.old, col.new)?
                }
            }

            if let Some(update) = &mut eval.update {
                for expr in update.values_mut() {
                    for col in &any_columns {
                        expr.replace_column(col.old, col.new)?
                    }
                }
            }
        }

        for column in mutation.field_index_map.values_mut() {
            if let Some(col) = any_columns.iter().find(|c| c.old.to_string() == *column) {
                *column = col.new.to_string()
            };
        }

        // update required columns
        for any_column in any_columns {
            mutation.required_columns.remove(&any_column.old);
            mutation.required_columns.insert(any_column.new);
        }

        let aggr_expr = self.bind_aggregate(&mut mutation.bind_context, input.clone())?;

        let input = if eval_scalar.items.is_empty() {
            aggr_expr
        } else {
            aggr_expr.build_unary(Arc::new(eval_scalar.into()))
        };

        let s_expr = Box::new(input.build_unary(Arc::new(mutation.into())));
        let Plan::DataMutation {
            schema, metadata, ..
        } = plan
        else {
            unreachable!()
        };
        Ok(Plan::DataMutation {
            s_expr: Box::new((*s_expr).into()),
            schema,
            metadata,
        })
    }
}

/// The bindings of the target fields an UPDATE reads, other than computed fields.
fn target_field_bindings(mutation: &crate::plans::Mutation) -> Vec<ColumnBinding> {
    let table_schema = mutation
        .metadata
        .read()
        .table(mutation.target_table_index)
        .table()
        .schema();
    table_schema
        .fields
        .iter()
        .filter_map(|field| {
            if field.computed_expr.is_some() {
                return None;
            }
            mutation
                .bind_context
                .columns
                .iter()
                .find(|binding| {
                    binding.table_index == Some(mutation.target_table_index)
                        && binding.column_name == field.name
                })
                .cloned()
        })
        .collect()
}

/// The columns that an `UPDATE ... FROM` with `error_on_nondeterministic_update = 0` takes the
/// `any()` of per target row: the columns its SET reads, other than `target_fields` and
/// `_row_id`.
fn any_column_bindings(
    mutation: &crate::plans::Mutation,
    target_fields: &[ColumnBinding],
) -> Vec<ColumnBinding> {
    let mut used_columns = BTreeSet::new();
    for update in mutation
        .matched_evaluators
        .iter()
        .flat_map(|eval| eval.update.iter())
    {
        for expr in update.values() {
            used_columns.extend(expr.used_columns());
        }
    }
    for binding in target_fields {
        used_columns.remove(&binding.index);
    }
    used_columns.remove(&mutation.row_id_index);
    used_columns
        .into_iter()
        .filter_map(|column| {
            mutation
                .bind_context
                .columns
                .iter()
                .find(|binding| binding.index == column)
                .cloned()
        })
        .collect()
}
