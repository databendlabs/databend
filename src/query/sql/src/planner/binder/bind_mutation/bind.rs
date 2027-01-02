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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use databend_common_ast::ParseError;
use databend_common_ast::ast::MatchOperation;
use databend_common_ast::ast::MatchedClause;
use databend_common_ast::ast::UnmatchedClause;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::FieldIndex;
use databend_common_expression::ICEBERG_ROW_ID_COLUMN_ID;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_pipeline::core::SharedLockGuard;

use crate::BindContext;
use crate::ColumnEntry;
use crate::ColumnSet;
use crate::IndexType;
use crate::Metadata;
use crate::ScalarBinder;
use crate::ScalarExpr;
use crate::Symbol;
use crate::TtlBinding;
use crate::binder::Binder;
use crate::binder::bind_mutation::mutation_expression::MutationExpression;
use crate::binder::bind_mutation::mutation_expression::MutationExpressionBindResult;
use crate::binder::util::TableIdentifier;
use crate::binder::wrap_cast;
use crate::normalize_identifier;
use crate::optimizer::ir::SExpr;
use crate::plans::MatchedEvaluator;
use crate::plans::Plan;
use crate::plans::RelOperator;
use crate::plans::UnmatchedEvaluator;
use crate::plans::all_matched_clauses_guarded;
use crate::plans::extend_required_eager_guard_columns;

#[derive(Default, Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum MutationType {
    #[default]
    Merge,
    Update,
    Delete,
}

impl fmt::Display for MutationType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            MutationType::Merge => write!(f, "MERGE"),
            MutationType::Update => write!(f, "UPDATE"),
            MutationType::Delete => write!(f, "DELETE"),
        }
    }
}

// Mutation strategies:
// (1) Direct: if the mutation filter is a simple expression, we use MutationSource to execute the mutation directly.
// (2) MatchedOnly: INNER JOIN.
// (3) NotMatchedOnly: LEFT/RIGHT OUTER JOIN.
// (4) MixedMatched: LEFT/RIGHT OUTER JOIN.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum MutationStrategy {
    Direct,
    MatchedOnly,
    NotMatchedOnly,
    MixedMatched,
}

pub struct Mutation {
    pub target_table_identifier: TableIdentifier,
    pub expression: MutationExpression,
    pub strategy: MutationStrategy,
    pub matched_clauses: Vec<MatchedClause>,
    pub unmatched_clauses: Vec<UnmatchedClause>,
    pub expected_ttl: Option<TtlBinding>,
}

impl Mutation {
    pub fn check_semantic(&self) -> Result<()> {
        Self::check_multi_match_clauses_semantic(&self.matched_clauses)?;
        Self::check_multi_unmatch_clauses_semantic(&self.unmatched_clauses)
    }

    pub fn check_multi_match_clauses_semantic(clauses: &[MatchedClause]) -> Result<()> {
        // Check match clauses.
        if clauses.len() > 1 {
            for (idx, clause) in clauses.iter().enumerate() {
                if clause.selection.is_none() && idx < clauses.len() - 1 {
                    return Err(ParseError(None,
                        "when there are multi matched clauses, we must have a condition for every one except the last one".to_string(),
                    ).into());
                }
            }
        }
        Ok(())
    }

    pub fn check_multi_unmatch_clauses_semantic(clauses: &[UnmatchedClause]) -> Result<()> {
        // Check unmatch clauses.
        if clauses.len() > 1 {
            for (idx, clause) in clauses.iter().enumerate() {
                if clause.selection.is_none() && idx < clauses.len() - 1 {
                    return Err(ParseError(None,
                        "when there are multi unmatched clauses, we must have a condition for every one except the last one".to_string(),
                    ).into());
                }
            }
        }
        Ok(())
    }
}

impl Binder {
    pub async fn bind_mutation(
        &mut self,
        bind_context: &mut BindContext,
        mutation: Mutation,
    ) -> Result<Plan> {
        mutation.check_semantic()?;

        let Mutation {
            target_table_identifier,
            expression,
            strategy,
            matched_clauses,
            unmatched_clauses,
            expected_ttl,
        } = mutation;

        let (catalog_name, database_name, table_name, table_name_alias) = (
            target_table_identifier.catalog_name(),
            target_table_identifier.database_name(),
            target_table_identifier.table_name(),
            target_table_identifier.table_name_alias(),
        );

        // Add table lock before execution.
        let lock_guard =
            if strategy != MutationStrategy::NotMatchedOnly && !self.maintains_stored_data {
                self.ctx
                    .clone()
                    .acquire_table_lock(
                        &catalog_name,
                        &database_name,
                        &table_name,
                        &LockTableOption::LockWithRetry,
                    )
                    .await
                    .map_err(|err| target_table_identifier.not_found_suggest_error(err))?
                    .map(SharedLockGuard::new)
            } else {
                None
            };

        let table = self
            .ctx
            .get_table(&catalog_name, &database_name, &table_name)
            .await?;
        // Taking the lock evicts the table used to build the MATERIALIZE TTL predicate.
        if let Some(ttl) = &expected_ttl {
            ttl.validate(table.get_table_info())?;
        }
        let table_schema = table.schema();
        let has_matched_update = matched_clauses
            .iter()
            .any(|c| matches!(c.operation, MatchOperation::Update { .. }));

        let mut bind_result = expression
            .bind_input(
                self,
                bind_context,
                table.clone(),
                &target_table_identifier,
                table_schema.clone(),
                expected_ttl.is_some() || self.maintains_stored_data,
                has_matched_update,
            )
            .await?;
        let target_table_index = bind_result.target_table_index;

        let target_table_name = if let Some(table_name_alias) = &table_name_alias {
            table_name_alias.clone()
        } else {
            table_name.clone()
        };

        let mut matched_evaluators = Vec::with_capacity(matched_clauses.len());
        let mut unmatched_evaluators = Vec::with_capacity(unmatched_clauses.len());
        let target_field_symbols =
            Self::build_target_field_symbols(&self.metadata.read(), target_table_index, &table)?;

        let name_resolution_ctx = self.name_resolution_ctx.clone();
        let mut scalar_binder = ScalarBinder::new(
            &mut bind_result.bind_context,
            self.ctx.clone(),
            &name_resolution_ctx,
            self.metadata.clone(),
            &[],
        );

        // Bind matched clause columns and add update fields and exprs
        for clause in &matched_clauses {
            matched_evaluators.push(
                self.bind_matched_clause(
                    &mut scalar_binder,
                    clause,
                    table_schema.clone(),
                    bind_result.all_source_columns.clone(),
                    &target_table_name,
                    &database_name,
                )
                .await?,
            );
        }

        let dest_entity_name = format!("{database_name}.{table_name}");
        // Bind not matched clause columns and add insert exprs
        for clause in &unmatched_clauses {
            unmatched_evaluators.push(
                self.bind_unmatched_clause(
                    &mut scalar_binder,
                    clause,
                    table_schema.clone(),
                    bind_result.all_source_columns.clone(),
                    dest_entity_name.clone(),
                )
                .await?,
            );
        }
        drop(scalar_binder);

        // Finalize the physical input only after clause binding. UPDATE assignments may bind
        // internal columns, which must select the scan-based mutation path instead of Direct.
        let bind_result = expression.finalize_input(
            self,
            table.clone(),
            &target_table_identifier,
            bind_result,
            has_matched_update,
        )?;
        let MutationExpressionBindResult {
            mut input,
            mut bind_context,
            mutation_type,
            mutation_strategy,
            target_table_index,
            target_scan_id,
            target_table_row_id_index,
            target_columns,
            ..
        } = bind_result;

        // Add every internal column discovered during binding to its scan.
        input = self.add_bound_columns_into_expr(&mut bind_context, input)?;

        let in_place = self.decide_in_place_update(
            &table,
            &bind_context,
            &input,
            &mutation_type,
            &mutation_strategy,
            target_table_index,
            target_table_row_id_index,
            &target_field_symbols,
            &mut matched_evaluators,
        )?;
        let required_columns = self.configure_target_execution_mode(
            &table,
            &bind_context,
            &mut input,
            &mutation_type,
            &mutation_strategy,
            target_table_index,
            target_scan_id,
            target_table_row_id_index,
            &target_columns,
            &matched_evaluators,
            in_place.is_some(),
        )?;

        let mutation = crate::plans::Mutation {
            catalog_name,
            database_name,
            table_name,
            bind_context: Box::new(bind_context.clone()),
            metadata: self.metadata.clone(),
            mutation_type,
            required_columns: Box::new(required_columns),
            matched_evaluators,
            unmatched_evaluators,
            target_table_index,
            target_scan_id,
            target_field_symbols,
            strategy: mutation_strategy.clone(),
            distributed: false,
            row_id_shuffle: true,
            row_id_index: target_table_row_id_index,
            source_lazy_tables: vec![],
            lock_guard,
            no_effect: false,
            predicate_column_index: None,
            direct_filter: vec![],
            truncate_table: false,
            expected_ttl: expected_ttl.map(|ttl| ttl.definition),
            in_place,
        };

        if mutation_strategy == MutationStrategy::NotMatchedOnly && !insert_only(&mutation) {
            return Err(ErrorCode::SemanticError(
                "For unmatched clause, then condition and exprs can only have source fields",
            ));
        }

        let schema = mutation.schema();
        let mut s_expr =
            SExpr::create_unary(Arc::new(RelOperator::Mutation(mutation)), Arc::new(input));

        // rewrite async function and udf
        s_expr = self.rewrite_udf(&mut bind_context, s_expr)?;
        if matches!(
            s_expr.plan(),
            RelOperator::Mutation(m) if m.strategy != MutationStrategy::Direct
        ) {
            if matches!(
                s_expr.plan(),
                RelOperator::Mutation(m) if m.mutation_type == MutationType::Merge
            ) && self.ctx.get_settings().get_enable_merge_into_row_fetch()?
                && let Some(child_arc) = s_expr.children.first().cloned()
            {
                let mut child = Arc::unwrap_or_clone(child_arc);
                let source_lazy_tables = if let RelOperator::Mutation(m) = s_expr.plan() {
                    super::source_lazy::prepare_merge_source_lazy_tables(
                        &self.metadata,
                        &mut child,
                        m.target_table_index,
                        &m.strategy,
                        &m.matched_evaluators,
                        &m.unmatched_evaluators,
                    )?
                } else {
                    vec![]
                };
                if !source_lazy_tables.is_empty() {
                    s_expr = s_expr.replace_children([Arc::new(child)]);
                    if let RelOperator::Mutation(mutation) = Arc::make_mut(&mut s_expr.plan) {
                        mutation.source_lazy_tables = source_lazy_tables;
                    }
                }
            }
            if let RelOperator::Mutation(mutation) = Arc::make_mut(&mut s_expr.plan) {
                mutation.refresh_clause_required_columns();
            }
        }

        Ok(Plan::DataMutation {
            s_expr: Box::new(s_expr.into()),
            schema,
            metadata: self.metadata.clone(),
        })
    }

    async fn bind_matched_clause(
        &mut self,
        scalar_binder: &mut ScalarBinder<'_>,
        clause: &MatchedClause,
        schema: TableSchemaRef,
        all_source_columns: Option<HashMap<FieldIndex, ScalarExpr>>,
        target_name: &str,
        database_name: &str,
    ) -> Result<MatchedEvaluator> {
        let condition = if let Some(expr) = &clause.selection {
            let (scalar_expr, _) = scalar_binder.bind(expr)?;
            if !self.check_allowed_scalar_expr_with_udf(&scalar_expr)? {
                return Err(ErrorCode::SemanticError(
                    "matched clause's condition can't contain subquery|window|aggregate|async functions"
                        .to_string(),
                )
                .set_span(scalar_expr.span()));
            }
            Some(scalar_expr)
        } else {
            None
        };

        let update = if let MatchOperation::Update {
            update_list,
            is_star,
        } = &clause.operation
        {
            if *is_star {
                all_source_columns
            } else {
                let mut update_columns = HashMap::with_capacity(update_list.len());
                for update_expr in update_list {
                    let (scalar_expr, _) = scalar_binder.bind(&update_expr.expr)?;
                    if !self.check_allowed_scalar_expr_with_udf(&scalar_expr)? {
                        return Err(ErrorCode::SemanticError(
                            "update clause's can't contain subquery|window|aggregate|udf functions"
                                .to_string(),
                        )
                        .set_span(scalar_expr.span()));
                    }
                    let col_name =
                        normalize_identifier(&update_expr.name, &self.name_resolution_ctx).name;
                    if let Some(tbl_identify) = &update_expr.table {
                        let update_table_name =
                            normalize_identifier(tbl_identify, &self.name_resolution_ctx).name;
                        if update_table_name != target_name {
                            return Err(ErrorCode::BadArguments(format!(
                                "Update Identify's `{}` should be `{}`",
                                update_table_name, target_name
                            )));
                        }
                    }

                    let (index, field) = Self::try_resolve_field_in_schema(
                        &schema,
                        &col_name,
                        &format!("{database_name}.{target_name}"),
                    )?;

                    if update_columns.contains_key(&index) {
                        return Err(ErrorCode::BadArguments(format!(
                            "Multiple assignments in the single statement to column `{}`",
                            col_name
                        )));
                    }

                    if field.computed_expr().is_some() {
                        return Err(ErrorCode::BadArguments(format!(
                            "The value specified for computed column '{}' is not allowed",
                            field.name()
                        )));
                    }

                    update_columns.insert(index, scalar_expr);
                }

                Some(update_columns)
            }
        } else {
            // delete
            None
        };

        Ok(MatchedEvaluator { condition, update })
    }

    async fn bind_unmatched_clause(
        &mut self,
        scalar_binder: &mut ScalarBinder<'_>,
        clause: &UnmatchedClause,
        table_schema: TableSchemaRef,
        all_source_columns: Option<HashMap<FieldIndex, ScalarExpr>>,
        dest_entity_name: String,
    ) -> Result<UnmatchedEvaluator> {
        let condition = if let Some(expr) = &clause.selection {
            let (scalar_expr, _) = scalar_binder.bind(expr)?;
            if !self.check_allowed_scalar_expr_with_udf(&scalar_expr)? {
                return Err(ErrorCode::SemanticError(
                    "unmatched clause's condition can't contain subquery|window|aggregate|async functions"
                        .to_string(),
                )
                .set_span(scalar_expr.span()));
            }
            Some(scalar_expr)
        } else {
            None
        };
        if clause.insert_operation.is_star {
            let all_source_columns = all_source_columns.ok_or_else(|| {
                ErrorCode::Internal("INSERT * has no source columns bound".to_string())
            })?;
            let mut values = Vec::with_capacity(table_schema.num_fields());
            for (index, field) in table_schema.fields().iter().enumerate() {
                if field.computed_expr().is_some() {
                    continue;
                }
                let scalar = all_source_columns.get(&index).ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "INSERT * has no source column for `{}`",
                        field.name()
                    ))
                })?;
                values.push(wrap_cast(scalar, &DataType::from(field.data_type())));
            }

            Ok(UnmatchedEvaluator {
                source_schema: Arc::new(Arc::new(table_schema.remove_computed_fields()).into()),
                condition,
                values,
            })
        } else {
            if clause.insert_operation.values.is_empty() {
                return Err(ErrorCode::SemanticError(
                    "Values lists must have at least one row".to_string(),
                ));
            }

            let mut values = Vec::with_capacity(clause.insert_operation.values.len());
            // Project target schema consistently with `INSERT INTO`, automatically excluding
            // computed columns when no explicit column list is provided.
            let columns = clause
                .insert_operation
                .columns
                .as_deref()
                .unwrap_or_default();
            let source_schema = self.schema_project(&table_schema, columns, &dest_entity_name)?;
            if clause.insert_operation.values.len() != source_schema.num_fields() {
                return Err(ErrorCode::SemanticError(
                    "insert columns and values are not matched".to_string(),
                ));
            }
            for (idx, expr) in clause.insert_operation.values.iter().enumerate() {
                let (mut scalar_expr, _) = scalar_binder.bind(expr)?;
                if !self.check_allowed_scalar_expr_with_udf(&scalar_expr)? {
                    return Err(ErrorCode::SemanticError(
                        "insert clause's can't contain subquery|window|aggregate|async functions"
                            .to_string(),
                    )
                    .set_span(scalar_expr.span()));
                }
                // type cast
                scalar_expr = wrap_cast(
                    &scalar_expr,
                    &DataType::from(source_schema.field(idx).data_type()),
                );

                values.push(scalar_expr);
            }

            Ok(UnmatchedEvaluator {
                source_schema: Arc::new(source_schema.into()),
                condition,
                values,
            })
        }
    }

    pub fn find_column_index(
        metadata: &Metadata,
        table_index: IndexType,
        col_name: &str,
    ) -> Result<Symbol> {
        for column_entry in metadata.columns_by_table_index(table_index) {
            if matches!(
                column_entry,
                ColumnEntry::BaseTableColumn(col)
                    if col.path_indices.is_none() && col.column_name == col_name
            ) {
                return Ok(column_entry.index());
            }
        }
        for column_entry in metadata.columns_by_table_index(table_index) {
            if col_name == column_entry.name() {
                return Ok(column_entry.index());
            }
        }
        Err(ErrorCode::BadArguments(format!(
            "not found col name: {}",
            col_name
        )))
    }

    fn build_target_field_symbols(
        metadata: &Metadata,
        target_table_index: IndexType,
        table: &Arc<dyn Table>,
    ) -> Result<BTreeMap<FieldIndex, Symbol>> {
        let schema = table.schema_with_stream();
        let mut symbols = BTreeMap::new();
        for (idx, field) in schema.fields().iter().enumerate() {
            let symbol = Self::find_column_index(metadata, target_table_index, field.name())?;
            symbols.insert(idx, symbol);
        }
        Ok(symbols)
    }

    /// Configures the target `Scan` and target-side `required_columns` in a single pass once the
    /// execution strategy (`Direct`, `NotMatchedOnly`, `InPlace`, or `CoW`) is finalized.
    #[allow(clippy::too_many_arguments)]
    fn configure_target_execution_mode(
        &self,
        table: &Arc<dyn Table>,
        bind_context: &BindContext,
        input: &mut SExpr,
        mutation_type: &MutationType,
        mutation_strategy: &MutationStrategy,
        target_table_index: IndexType,
        target_scan_id: usize,
        target_table_row_id_index: Symbol,
        target_columns: &ColumnSet,
        matched_evaluators: &[MatchedEvaluator],
        is_in_place: bool,
    ) -> Result<ColumnSet> {
        let mut required_columns = ColumnSet::new();
        match mutation_strategy {
            MutationStrategy::Direct => {
                required_columns.extend(target_columns.iter().copied());
                required_columns.extend(bind_context.bound_internal_columns.values().copied());
            }
            MutationStrategy::NotMatchedOnly => {}
            MutationStrategy::MatchedOnly | MutationStrategy::MixedMatched if is_in_place => {
                required_columns.insert(target_table_row_id_index);
                if all_matched_clauses_guarded(mutation_strategy, matched_evaluators) {
                    extend_required_eager_guard_columns(
                        &self.metadata,
                        target_table_index,
                        matched_evaluators,
                        &mut required_columns,
                    );
                }
            }
            MutationStrategy::MatchedOnly | MutationStrategy::MixedMatched => {
                // A DELETE uses only the `_row_id` of the rows this scan matches. When it rewrites
                // a block, it reads the block again and computes the stream columns of the rows it
                // keeps; a block whose rows are all deleted is dropped without reading it. So the
                // scan neither requires nor fills in the stream columns, and a filter on a stream
                // column sees the stored value, as in a SELECT.
                let update_stream_columns =
                    table.change_tracking_enabled() && *mutation_type != MutationType::Delete;
                let is_lazy_table = match mutation_type {
                    MutationType::Merge => {
                        self.ctx.get_settings().get_enable_merge_into_row_fetch()?
                            && table.supported_lazy_materialize()
                    }
                    MutationType::Update => table.supported_lazy_materialize(),
                    MutationType::Delete => false,
                };
                *input = MutationExpression::configure_cow_target_scan(
                    input,
                    target_scan_id,
                    is_lazy_table,
                    update_stream_columns,
                );
                required_columns.insert(target_table_row_id_index);
                if matched_evaluators.iter().any(|ev| ev.update.is_some())
                    && table.preserves_iceberg_row_id_on_update()
                    && let Some(iceberg_row_id_sym) = self
                        .metadata
                        .read()
                        .internal_column_index(target_table_index, ICEBERG_ROW_ID_COLUMN_ID)
                {
                    required_columns.insert(iceberg_row_id_sym);
                }
                for (&(tbl_idx, _), &col_sym) in &bind_context.bound_internal_columns {
                    if tbl_idx == target_table_index {
                        required_columns.insert(col_sym);
                    }
                }
                if update_stream_columns {
                    let metadata = self.metadata.read();
                    for stream_column in table.stream_columns() {
                        required_columns.insert(Self::find_column_index(
                            &metadata,
                            target_table_index,
                            stream_column.column_name(),
                        )?);
                    }
                }
                if !is_lazy_table && *mutation_type != MutationType::Delete {
                    required_columns.extend(target_columns.iter().copied());
                }
            }
        }
        Ok(required_columns)
    }
}

fn insert_only(mutation: &crate::plans::Mutation) -> bool {
    let metadata = mutation.metadata.read();
    let target_table_columns: HashSet<Symbol> = metadata
        .columns_by_table_index(mutation.target_table_index)
        .map(|column| column.index())
        .collect();

    for evaluator in &mutation.unmatched_evaluators {
        if evaluator.condition.is_some() {
            let condition = evaluator.condition.as_ref().unwrap();
            for column in condition.used_columns() {
                if target_table_columns.contains(&column) {
                    return false;
                }
            }
        }

        for value in &evaluator.values {
            for column in value.used_columns() {
                if target_table_columns.contains(&column) {
                    return false;
                }
            }
        }
    }
    true
}
