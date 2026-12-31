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

use databend_common_ast::ast::Expr;
use databend_common_ast::ast::JoinCondition;
use databend_common_ast::ast::JoinOperator;
use databend_common_ast::ast::TableAlias;
use databend_common_ast::ast::TableReference;
use databend_common_catalog::plan::InternalColumn;
use databend_common_catalog::plan::InternalColumnType;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BLOCK_NAME_COLUMN_ID;
use databend_common_expression::ICEBERG_ROW_ID_COL_NAME;
use databend_common_expression::ROW_ID_COL_NAME;
use databend_common_expression::ROW_ID_COLUMN_ID;
use databend_common_expression::SEGMENT_NAME_COLUMN_ID;
use databend_common_expression::Symbol;
use databend_common_expression::TableSchema;
use log::error;

use crate::BindContext;
use crate::ColumnBinding;
use crate::ColumnBindingBuilder;
use crate::ColumnSet;
use crate::ScalarBinder;
use crate::ScalarExpr;
use crate::Visibility;
use crate::binder::Any;
use crate::binder::Binder;
use crate::binder::InternalColumnBinding;
use crate::binder::MutationStrategy;
use crate::binder::MutationType;
use crate::binder::into_conjunctions;
use crate::binder::util::TableIdentifier;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::operator::SubqueryDecorrelatorOptimizer;
use crate::planner::semantic::NameResolutionContext;
use crate::plans::BoundColumnRef;
use crate::plans::Filter;
use crate::plans::Join;
use crate::plans::JoinType;
use crate::plans::MutationSource;
use crate::plans::Operator;
use crate::plans::RelOperator;
use crate::plans::SubqueryExpr;
use crate::plans::Visitor;

pub enum MutationExpression {
    Merge {
        target: TableReference,
        source: TableReference,
        match_expr: Expr,
        has_star_clause: bool,
        mutation_strategy: MutationStrategy,
    },
    Update {
        target: TableReference,
        from: Option<TableReference>,
        filter: Option<Expr>,
    },
    Delete {
        target: TableReference,
        from: Option<TableReference>,
        filter: Option<Expr>,
    },
}

impl MutationExpression {
    pub async fn bind_input(
        &self,
        binder: &mut Binder,
        bind_context: &mut BindContext,
        target_table: Arc<dyn Table>,
        target_table_identifier: &TableIdentifier,
        target_table_schema: Arc<TableSchema>,
        bypass_row_access_policy: bool,
        has_matched_update: bool,
    ) -> Result<MutationExpressionBindResult> {
        let mutation_type = self.mutation_type();

        match self {
            MutationExpression::Merge {
                target,
                source,
                match_expr,
                has_star_clause,
                mutation_strategy,
            } => {
                // Bind source table reference.
                let (source_s_expr, mut source_context) =
                    binder.bind_table_reference(bind_context, source)?;

                // Mutation targets must use their physical table schema. In particular, an MV
                // target cannot use normal MV read binding because that hides internal columns.
                let target_alias = match target {
                    TableReference::Table { alias, .. } => alias,
                    _ => {
                        return Err(ErrorCode::Internal(
                            "mutation target must be a physical table",
                        ));
                    }
                };
                let (mut target_s_expr, mut target_context) = binder.bind_physical_table(
                    bind_context,
                    &target_table_identifier.database_name(),
                    target_table_identifier.table_name_alias(),
                    target_table.clone(),
                    target_alias,
                    false,
                )?;
                let target_scan_id = Self::find_target_scan_id(&target_s_expr)?;
                let target_columns = target_context.column_set();

                // Get target table index.
                let target_table_index = binder
                    .metadata
                    .read()
                    .get_table_index(
                        Some(target_table_identifier.database_name().as_str()),
                        target_table_identifier.table_name().as_str(),
                    )
                    .ok_or_else(|| ErrorCode::Internal("Can't get target table index"))?;

                // Remove stream columns in source context.
                source_context.columns.retain(|col| {
                    let read_guard = binder.metadata.read();
                    let column_entry = read_guard.column(col.index);
                    !column_entry.is_stream_column()
                });

                // When there is "update *" or "insert *", prepare all source columns.
                let all_source_columns = Self::all_source_columns(
                    *has_star_clause,
                    &source_context,
                    target_table_schema,
                )?;

                // Insert-only (`NotMatchedOnly`) never reads or rewrites matched target rows, so it
                // must not bind or scan `_row_id` on the target table.
                let target_table_row_id_index =
                    if *mutation_strategy == MutationStrategy::NotMatchedOnly {
                        if !target_table.supported_internal_column(ROW_ID_COLUMN_ID) {
                            return Err(ErrorCode::Unimplemented(format!(
                                "Table {} does not support {}",
                                target_table_identifier.table_name(),
                                MutationType::Merge,
                            )));
                        }
                        Symbol::DUMMY_COLUMN
                    } else {
                        let row_id_sym = binder.add_row_id_column(
                            &mut target_context,
                            target_table_identifier,
                            target_table_index,
                            &mut target_s_expr,
                            MutationType::Merge,
                        )?;
                        if has_matched_update && target_table.preserves_iceberg_row_id_on_update() {
                            binder.add_iceberg_row_id_column(
                                &mut target_context,
                                target_table_identifier,
                                target_table_index,
                                &mut target_s_expr,
                            )?;
                        }
                        row_id_sym
                    };

                // Target scan starts clean (`is_lazy_table = false`, `update_stream_columns = false`);
                // `bind_mutation` configures CoW scan flags once only if in-place execution declines.
                let (join_s_expr, bind_context) = binder
                    .bind_merge_into_join(
                        bind_context,
                        target_context,
                        source_context,
                        target_s_expr,
                        source_s_expr,
                        match mutation_strategy {
                            MutationStrategy::MatchedOnly => JoinOperator::Inner,
                            MutationStrategy::NotMatchedOnly => JoinOperator::RightAnti,
                            MutationStrategy::MixedMatched => JoinOperator::RightOuter,
                            MutationStrategy::Direct => unreachable!(),
                        },
                        JoinCondition::On(Box::new(match_expr.clone())),
                    )
                    .await?;

                Ok(MutationExpressionBindResult {
                    input: join_s_expr,
                    mutation_type,
                    mutation_strategy: mutation_strategy.clone(),
                    target_columns,
                    bind_context,
                    all_source_columns,
                    target_table_index,
                    target_scan_id,
                    target_table_row_id_index,
                    source: None,
                    predicates: vec![],
                })
            }
            MutationExpression::Update {
                target,
                from,
                filter,
            }
            | MutationExpression::Delete {
                target,
                from,
                filter,
            } => {
                // Mutation targets must use their physical table schema.
                let target_alias = match target {
                    TableReference::Table { alias, .. } => alias,
                    _ => {
                        return Err(ErrorCode::Internal(
                            "mutation target must be a physical table",
                        ));
                    }
                };
                let (s_expr, mut bind_context) = binder.bind_physical_table(
                    bind_context,
                    &target_table_identifier.database_name(),
                    target_table_identifier.table_name_alias(),
                    target_table.clone(),
                    target_alias,
                    bypass_row_access_policy,
                )?;
                let target_scan_id = Self::find_target_scan_id(&s_expr)?;
                let target_columns = bind_context.column_set();

                // Note: We intentionally get target table index before binding source table,
                // because source table may contain tables with same name as target table,
                // which could cause us to get wrong table index if we do it later.
                let target_table_index = binder
                    .metadata
                    .read()
                    .get_table_index(
                        Some(target_table_identifier.database_name().as_str()),
                        target_table_identifier.table_name().as_str(),
                    )
                    .ok_or_else(|| ErrorCode::Internal("Can't get target table index"))?;

                let from_s_expr = if let Some(from) = from {
                    let (from_s_expr, mut from_context) =
                        binder.bind_table_reference(&mut bind_context, from)?;
                    // Remove stream columns in source context.
                    let read_guard = binder.metadata.read();
                    from_context.columns.retain(|col| {
                        let column_entry = read_guard.column(col.index);
                        !column_entry.is_stream_column()
                    });
                    for column in from_context.columns.iter() {
                        bind_context.add_column_binding(column.clone());
                    }
                    Some(from_s_expr)
                } else {
                    None
                };

                // Phase 1 only binds the mutation input and filter. UPDATE assignments are bound
                // by `bind_mutation` before the strategy and physical input are finalized.
                let (mutation_strategy, predicates) =
                    binder.process_filter(&mut bind_context, filter, bypass_row_access_policy)?;

                Ok(MutationExpressionBindResult {
                    input: s_expr,
                    mutation_type,
                    mutation_strategy,
                    target_columns,
                    bind_context,
                    all_source_columns: None,
                    target_table_index,
                    target_scan_id,
                    target_table_row_id_index: Symbol::DUMMY_COLUMN,
                    source: from_s_expr,
                    predicates,
                })
            }
        }
    }

    /// Finalize an UPDATE/DELETE input after all mutation clauses have been bound.
    ///
    /// Clause binding may discover internal columns in UPDATE assignments. Delaying strategy
    /// selection until this point ensures those columns route the mutation through a table scan.
    pub fn finalize_input(
        &self,
        binder: &mut Binder,
        target_table: Arc<dyn Table>,
        target_table_identifier: &TableIdentifier,
        mut result: MutationExpressionBindResult,
        has_matched_update: bool,
    ) -> Result<MutationExpressionBindResult> {
        if matches!(self, MutationExpression::Merge { .. }) {
            return Ok(result);
        }

        let source = result.source.take();
        let predicates = std::mem::take(&mut result.predicates);

        // A DELETE reading only `_block_name` and `_segment_name` of the target stays direct:
        // its pruning deletes the segments and blocks they fully match, and its source
        // evaluates them on the other blocks. Other internal columns need the scan-based path.
        let target_internal_columns = result
            .bind_context
            .bound_internal_columns
            .iter()
            .filter(|((table_index, _), _)| *table_index == result.target_table_index)
            .map(|((_, column_id), symbol)| (*column_id, *symbol))
            .collect::<Vec<_>>();
        let is_delete = result.mutation_type == MutationType::Delete;
        let needs_scan = target_internal_columns.iter().any(|(column_id, _)| {
            !is_delete || !matches!(*column_id, BLOCK_NAME_COLUMN_ID | SEGMENT_NAME_COLUMN_ID)
        });
        if source.is_some()
            || needs_scan
            || !target_table.supported_internal_column(BLOCK_NAME_COLUMN_ID)
        {
            result.mutation_strategy = MutationStrategy::MatchedOnly;
        }

        if result.mutation_strategy == MutationStrategy::Direct {
            let table_schema = target_table
                .schema_with_stream()
                .remove_virtual_computed_fields();
            let mut columns = result.target_columns.clone();
            columns.extend(target_internal_columns.iter().map(|(_, symbol)| *symbol));
            let mutation_source = MutationSource {
                schema: table_schema,
                columns,
                table_index: result.target_table_index,
                mutation_type: result.mutation_type.clone(),
                secure_predicates: vec![],
                user_predicates: vec![],
                predicate_column_index: None,
                read_partition_columns: Default::default(),
            };

            // Direct mutation inherits row-access predicates from Scan's secure predicates.
            result.input = Self::replace_scan_with_mutation_source(&result.input, mutation_source)?;

            if !predicates.is_empty() {
                result.input = SExpr::create_unary(
                    Arc::new(Filter { predicates }.into()),
                    Arc::new(result.input),
                );
            }

            return Ok(result);
        }

        // Add internal column `_row_id` to the target scan before decorrelating subqueries so
        // `derive_decorrelated_scan` clones never carry `target_table_row_id_index`.
        result.target_table_row_id_index = binder.add_row_id_column(
            &mut result.bind_context,
            target_table_identifier,
            result.target_table_index,
            &mut result.input,
            result.mutation_type.clone(),
        )?;
        if has_matched_update && target_table.preserves_iceberg_row_id_on_update() {
            binder.add_iceberg_row_id_column(
                &mut result.bind_context,
                target_table_identifier,
                result.target_table_index,
                &mut result.input,
            )?;
        }

        if let Some(source) = source {
            let join_plan = Join {
                equi_conditions: vec![],
                non_equi_conditions: vec![],
                join_type: JoinType::Cross,
                marker_index: None,
                from_correlated_subquery: true,
                mark_nulls_from_key: false,
                is_lateral: false,
                single_to_inner: None,
                build_side_cache_info: None,
                spatial_join: None,
                runtime_filters: vec![],
            };
            result.input = SExpr::create_binary(
                Arc::new(join_plan.into()),
                Arc::new(result.input),
                Arc::new(source),
            );
        }

        if !predicates.is_empty() {
            result.input = SExpr::create_unary(
                Arc::new(Filter { predicates }.into()),
                Arc::new(result.input),
            );
        }

        let opt_ctx = OptimizerContext::new(
            binder.ctx.clone(),
            binder.metadata.clone(),
            binder.ctx.get_function_context()?,
        );
        let mut rewriter = SubqueryDecorrelatorOptimizer::new(opt_ctx, None);
        result.input = rewriter.optimize_sync(result.input)?;

        Ok(result)
    }

    pub fn mutation_type(&self) -> MutationType {
        match self {
            MutationExpression::Merge { .. } => MutationType::Merge,
            MutationExpression::Update { .. } => MutationType::Update,
            MutationExpression::Delete { .. } => MutationType::Delete,
        }
    }

    /// The source column that `UPDATE *` and `INSERT *` assign to each non-computed field of the
    /// target, by name, keyed by the index of the field in `target_table_schema` as the fields
    /// that `UPDATE SET` assigns are. `None` without such a clause.
    pub fn all_source_columns(
        has_star_clause: bool,
        source_context: &BindContext,
        target_table_schema: Arc<TableSchema>,
    ) -> Result<Option<HashMap<usize, ScalarExpr>>> {
        if !has_star_clause {
            return Ok(None);
        }

        let mut all_columns = HashMap::with_capacity(target_table_schema.num_fields());
        // Use Vec as value, since there may be duplicate names.
        let mut name_map = HashMap::<String, Vec<ColumnBinding>>::new();
        for column in source_context.columns.iter() {
            name_map
                .entry(column.column_name.clone())
                .or_default()
                .push(column.clone());
        }

        for (field_idx, field) in target_table_schema.fields.iter().enumerate() {
            if field.computed_expr().is_some() {
                continue;
            }
            let column = match name_map.get(field.name()) {
                None => {
                    return Err(ErrorCode::SemanticError(format!(
                        "Column `{}` is not found in the mutation source output",
                        field.name
                    )));
                }
                Some(indices) => {
                    if indices.len() != 1 {
                        return Err(ErrorCode::SemanticError(format!(
                            "There should be only one column `{}` in the mutation source output, but we get {}",
                            field.name,
                            indices.len()
                        )));
                    }

                    indices[0].clone()
                }
            };
            let column = ColumnBindingBuilder::new(
                field.name.to_string(),
                column.index,
                column.data_type,
                Visibility::Visible,
            )
            .build();
            let col = ScalarExpr::BoundColumnRef(BoundColumnRef { span: None, column });

            all_columns.insert(field_idx, col);
        }
        Ok(Some(all_columns))
    }

    fn find_target_scan_id(s_expr: &SExpr) -> Result<usize> {
        match s_expr.plan() {
            RelOperator::Scan(scan) => Ok(scan.scan_id),
            _ if s_expr.arity() == 1 => Self::find_target_scan_id(s_expr.unary_child()),
            _ => Err(ErrorCode::Internal(
                "Expected Scan leaf in bound mutation target".to_string(),
            )),
        }
    }

    /// Configures CoW lazy materialization and stream-column generation on the original mutation
    /// target `Scan` identified by `target_scan_id`, never touching `derive_decorrelated_scan`
    /// copies created by subquery decorrelation.
    pub(super) fn configure_cow_target_scan(
        s_expr: &SExpr,
        target_scan_id: usize,
        is_lazy_table: bool,
        update_stream_columns: bool,
    ) -> SExpr {
        if !is_lazy_table && !update_stream_columns {
            return s_expr.clone();
        }
        match s_expr.plan() {
            RelOperator::Scan(scan) if scan.scan_id == target_scan_id => {
                let mut scan = scan.clone();
                scan.is_lazy_table = is_lazy_table;
                scan.set_update_stream_columns(update_stream_columns);
                SExpr::create_leaf(Arc::new(scan.into()))
            }
            _ => {
                let children: Vec<_> = s_expr
                    .children()
                    .map(|child| {
                        Arc::new(Self::configure_cow_target_scan(
                            child,
                            target_scan_id,
                            is_lazy_table,
                            update_stream_columns,
                        ))
                    })
                    .collect();
                if children.is_empty() {
                    s_expr.clone()
                } else {
                    s_expr.replace_children(children)
                }
            }
        }
    }

    /// Replace the Scan leaf node with a MutationSource, inheriting secure predicates
    /// directly from the Scan's `secure_predicates` field.
    fn replace_scan_with_mutation_source(
        s_expr: &SExpr,
        mutation_source: MutationSource,
    ) -> Result<SExpr> {
        match s_expr.plan() {
            RelOperator::Scan(scan) => {
                let mut mutation_source = mutation_source;
                mutation_source.secure_predicates =
                    scan.secure_predicates.clone().unwrap_or_default();
                Ok(SExpr::create_leaf(Arc::new(RelOperator::MutationSource(
                    mutation_source,
                ))))
            }
            _ => {
                if s_expr.arity() != 1 {
                    error!(
                        "Expected unary operator above Scan in mutation target, \
                         got {:?} with arity {}",
                        s_expr.plan().rel_op(),
                        s_expr.arity(),
                    );
                    return Err(ErrorCode::Internal(
                        "Expected unary operator above Scan in mutation target".to_string(),
                    ));
                }
                let child =
                    Self::replace_scan_with_mutation_source(s_expr.unary_child(), mutation_source)?;
                Ok(s_expr.replace_children(vec![Arc::new(child)]))
            }
        }
    }
}

impl Binder {
    /// Bind a mutation target as its concrete physical table.
    ///
    /// Mutation targets are not ordinary read-side table references: they cannot be table
    /// functions or subqueries, and View/MV expansion would expose a logical query rather than
    /// the storage rows that UPDATE/DELETE/MERGE must locate. Binding the already-resolved table
    /// directly also preserves physical-only columns such as an MV's `_mv_source_row_id` and the
    /// internal `_row_id` used by the mutation pipeline.
    fn bind_physical_table(
        &mut self,
        bind_context: &BindContext,
        database: &str,
        table_alias_name: Option<String>,
        table: Arc<dyn Table>,
        alias: &Option<TableAlias>,
        bypass_row_access_policy: bool,
    ) -> Result<(SExpr, BindContext)> {
        let table_index = self.metadata.write().add_table(
            table.get_table_info().catalog().to_string(),
            database.to_string(),
            table,
            table_alias_name,
            false,
            false,
            None,
        );
        let (s_expr, mut target_context) = self.bind_base_table_with_policy(
            bind_context,
            database,
            table_index,
            None,
            &None,
            true,
            !bypass_row_access_policy,
        )?;
        if let Some(alias) = alias {
            target_context.apply_table_alias(alias, &self.name_resolution_ctx)?;
        }
        Ok((s_expr, target_context))
    }

    fn add_row_id_column(
        &mut self,
        bind_context: &mut BindContext,
        target_table_identifier: &TableIdentifier,
        table_index: usize,
        expr: &mut SExpr,
        mutation_type: MutationType,
    ) -> Result<Symbol> {
        let row_id_column_binding = InternalColumnBinding {
            database_name: Some(target_table_identifier.database_name()),
            table_name: Some(target_table_identifier.table_name()),
            internal_column: InternalColumn {
                column_name: ROW_ID_COL_NAME.to_string(),
                column_type: InternalColumnType::RowId,
            },
        };

        let column_binding = match bind_context.add_internal_column_binding(
            &row_id_column_binding,
            self.metadata.clone(),
            Some(table_index),
            true,
        ) {
            Ok(column_binding) => column_binding,
            Err(_) => {
                return Err(ErrorCode::Unimplemented(format!(
                    "Table {} does not support {}",
                    target_table_identifier.table_name(),
                    mutation_type,
                )));
            }
        };

        let row_id_index = column_binding.index;

        *expr = expr.add_column_index_to_scans(table_index, row_id_index);

        self.metadata
            .write()
            .set_table_row_id_index(table_index, row_id_index);

        Ok(row_id_index)
    }

    fn add_iceberg_row_id_column(
        &mut self,
        bind_context: &mut BindContext,
        target_table_identifier: &TableIdentifier,
        table_index: usize,
        expr: &mut SExpr,
    ) -> Result<Symbol> {
        let binding = InternalColumnBinding {
            database_name: Some(target_table_identifier.database_name()),
            table_name: Some(target_table_identifier.table_name()),
            internal_column: InternalColumn {
                column_name: ICEBERG_ROW_ID_COL_NAME.to_string(),
                column_type: InternalColumnType::IcebergRowId,
            },
        };
        let column_binding = bind_context.add_internal_column_binding(
            &binding,
            self.metadata.clone(),
            Some(table_index),
            false,
        )?;
        let col_index = column_binding.index;
        *expr = expr.add_column_index_to_scans(table_index, col_index);
        Ok(col_index)
    }

    pub(in crate::planner::binder) fn process_filter(
        &self,
        bind_context: &mut BindContext,
        filter: &Option<Expr>,
        ttl_maintenance: bool,
    ) -> Result<(MutationStrategy, Vec<ScalarExpr>)> {
        if let Some(expr) = filter {
            let stored_names = NameResolutionContext::preserve_identifier_case();
            let names = if ttl_maintenance {
                &stored_names
            } else {
                &self.name_resolution_ctx
            };
            let mut scalar_binder = ScalarBinder::new(
                bind_context,
                self.ctx.clone(),
                names,
                self.metadata.clone(),
                &[],
            );
            if ttl_maintenance {
                scalar_binder.without_masking_policy();
            }
            let (scalar, _) = scalar_binder.bind(expr)?;
            if !self.check_allowed_scalar_expr_with_subquery(&scalar)? {
                return Err(ErrorCode::SemanticError(
                    "filter in mutation statement can't contain window|aggregate|async functions"
                        .to_string(),
                )
                .set_span(scalar.span()));
            }
            let strategy = if !self.has_subquery(&scalar)? && scalar.get_udf_names()?.is_empty() {
                MutationStrategy::Direct
            } else {
                MutationStrategy::MatchedOnly
            };
            let predicates = into_conjunctions(scalar).collect();
            Ok((strategy, predicates))
        } else {
            Ok((MutationStrategy::Direct, vec![]))
        }
    }

    fn has_subquery(&self, scalar: &ScalarExpr) -> Result<bool> {
        struct SubqueryVisitor {
            found_subquery: bool,
        }

        impl<'a> Visitor<'a> for SubqueryVisitor {
            fn visit_subquery(&mut self, _: &'a SubqueryExpr) -> Result<()> {
                self.found_subquery = true;
                Ok(())
            }
        }

        let mut subquery_visitor = SubqueryVisitor {
            found_subquery: false,
        };
        subquery_visitor.visit(scalar)?;

        Ok(subquery_visitor.found_subquery)
    }

    pub(crate) fn check_allowed_scalar_expr_with_subquery(
        &self,
        scalar: &ScalarExpr,
    ) -> Result<bool> {
        let f = |scalar: &ScalarExpr| {
            matches!(
                scalar,
                ScalarExpr::WindowFunction(_) | ScalarExpr::AsyncFunctionCall(_)
            ) || scalar.is_aggregate()
        };

        let mut any = Any::new(&f);
        any.visit(scalar)?;
        Ok(!any.result())
    }
}

pub struct MutationExpressionBindResult {
    pub input: SExpr,
    pub bind_context: BindContext,
    pub mutation_type: MutationType,
    pub mutation_strategy: MutationStrategy,
    pub target_table_index: usize,
    pub target_scan_id: usize,
    pub target_table_row_id_index: Symbol,
    pub target_columns: ColumnSet,
    pub all_source_columns: Option<HashMap<usize, ScalarExpr>>,
    pub source: Option<SExpr>,
    pub predicates: Vec<ScalarExpr>,
}
