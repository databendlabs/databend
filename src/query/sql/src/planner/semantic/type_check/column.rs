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

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::types::DataType;

use super::CoreExprArena;
use super::CoreExprId;
use super::TypeCheckAdapter;
use super::TypeChecker;
use super::column_masking_policy;
use crate::ColumnEntry;
use crate::binder::AliasLookup;
use crate::binder::InternalColumnBinding;
use crate::binder::ItemValues;
use crate::binder::NameOrder;
use crate::binder::ResolvedRef;
use crate::binder::SelectItemId;
use crate::planner::semantic::normalize_identifier;
use crate::plans::BoundColumnRef;
use crate::plans::ScalarExpr;

impl<'a, A> TypeChecker<'a, A>
where A: TypeCheckAdapter
{
    /// Bind the column reference `column_ref` at `id` of `arena`, to what its
    /// name is resolved to, see `CoreExprArena::resolved_ref`. The SELECT
    /// items it refers to have the values of `item_values`.
    pub(super) fn resolve_column_ref(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        span: Span,
        column_ref: &ColumnRef,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        let mut reference = match arena.resolved_ref(id) {
            Some(reference) => reference?.clone(),
            None => {
                return Err(ErrorCode::Internal(format!(
                    "{column_ref} is bound as a column reference but is none"
                )));
            }
        };
        if self.sql_udf_having_argument
            && matches!(reference, ResolvedRef::Items(_))
            && let ColumnID::Name(name) = &column_ref.column
        {
            let names = self.column_names();
            let name = normalize_identifier(name, names);
            // HAVING normally prefers aliases. When the UDF reads this
            // argument before grouping, allow only a same-named input column.
            reference = self.bind_context.try_resolve_name_in(
                NameOrder::ColumnsOnly, None, None, &name, AliasLookup::all(&[]), names,
            )?.ok_or_else(|| ErrorCode::SemanticError(format!(
                "SELECT alias `{name}` cannot be used in a pre-aggregate SQL UDF argument in HAVING",
                name = name.name,
            )).set_span(span))?;
        }
        let values = self.item_values;
        self.bind_reference(span, column_ref, reference, values)
    }

    /// Bind `column_ref`, which refers to the SELECT items `items`: to the
    /// value of the item, taken by its position from `values`. Several items
    /// are one if their values are equal, and ambiguous otherwise.
    fn bind_select_items(
        &mut self,
        span: Span,
        column_ref: &ColumnRef,
        items: &[SelectItemId],
        values: ItemValues<'_>,
    ) -> Result<ScalarExpr> {
        let (name, name_span) = match &column_ref.column {
            ColumnID::Name(ident) => (
                normalize_identifier(ident, self.column_names()).name,
                ident.span,
            ),
            ColumnID::Position(_) => (column_ref.to_string(), span),
        };
        match values {
            ItemValues::Bound(values) => {
                let mut first: Option<(SelectItemId, &ScalarExpr)> = None;
                for item in items {
                    let Some((_, value)) = values.get(item.position()) else {
                        return Err(ErrorCode::Internal(format!(
                            "SELECT item {} that {name} refers to has no value where it is bound",
                            item.position() + 1
                        ))
                        .set_span(span));
                    };
                    match first {
                        Some((_, first)) if first != value => {
                            return Err(ErrorCode::SemanticError(format!(
                                "column {name} reference or alias is ambiguous, please use another alias name",
                            ))
                            .set_span(name_span));
                        }
                        Some(_) => {}
                        None => first = Some((*item, value)),
                    }
                }
                let Some((item, value)) = first else {
                    return Err(ErrorCode::Internal(format!(
                        "{name} refers to no SELECT item"
                    )));
                };
                self.resolve_grouped_alias(item.position(), value.clone())
            }
            ItemValues::PreAggregate => {
                let positions = items.iter().map(|item| item.position()).collect::<Vec<_>>();
                self.resolve_pre_aggregate_alias(span, &name, &positions)
            }
        }
    }

    /// Bind `column_ref`, which refers to `reference`, whose SELECT items have
    /// the values `values`.
    fn bind_reference(
        &mut self,
        span: Span,
        column_ref: &ColumnRef,
        reference: ResolvedRef,
        values: ItemValues<'_>,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        let column = match reference {
            ResolvedRef::LambdaParam(param) => match self.lambda_param(param) {
                Some(param) => ResolvedRef::Column(param.clone()),
                None => {
                    return Err(ErrorCode::Internal(format!(
                        "{column_ref} is a parameter of a lambda whose body is not being bound"
                    )));
                }
            },
            reference => reference,
        };
        let (scalar, data_type) = match column {
            ResolvedRef::LambdaParam(_) => unreachable!("lambda parameters are columns here"),
            ResolvedRef::Parameter(param) => self.bind_parameter(span, column_ref, param)?,
            ResolvedRef::Column(column) => {
                // A path expression constructs virtual bindings internally. An SQL identifier
                // must not expose those raw bindings after a policy or WHERE created them.
                let raw_masked_virtual = {
                    let metadata = self.metadata.read();
                    match metadata.columns().get(column.index.as_usize()) {
                        Some(ColumnEntry::VirtualColumn(virtual_column)) => metadata
                            .table(virtual_column.table_index)
                            .table()
                            .get_table_info()
                            .meta
                            .column_mask_policy_columns_ids
                            .contains_key(&virtual_column.source_column_id),
                        _ => false,
                    }
                };
                if raw_masked_virtual {
                    return Err(ErrorCode::SemanticError(
                        "Internal virtual columns of masked columns cannot be referenced by name",
                    )
                    .set_span(span));
                }
                if let Some(virtual_expr) = column.virtual_expr {
                    if self.forbid_virtual_computed_column {
                        return Err(ErrorCode::SemanticError(
                            "TTL expression must not reference a virtual computed column",
                        ));
                    }
                    // TODO: Rebinding the stored expression at the reference site
                    // lets a lambda parameter shadow a table column. Check
                    // `array_transform(xs, a -> t.v)` where v is defined as a + 1.
                    let sql_tokens = tokenize_sql(virtual_expr.as_str())?;
                    let expr = parse_expr(&sql_tokens, self.dialect)?;
                    let resolved = self.resolve(&expr)?;
                    return Ok(Box::new(
                        crate::binder::widen_virtual_expr_to_declared_type(
                            *resolved,
                            &column.data_type,
                        ),
                    ));
                } else {
                    // The column is masked if it is a base column of a table
                    // that attaches a policy to it, identified by its symbol,
                    // see `masking.rs`, unless a SELECT WHERE reads it unmasked.
                    let policy = if self.apply_masking_policy {
                        let metadata = self.metadata.read();
                        column_masking_policy(&metadata, self.dialect, column.index)
                    } else {
                        None
                    };
                    if let Some(policy) = policy
                        && !(self.masking_where_aliases.is_some() && policy.unmasked_in_where)
                        && let Some(masked) = self.apply_masking_policy(&column, policy)?
                    {
                        return Ok(masked);
                    }

                    self.check_grouping_column(span, &column)?;
                    let data_type = *column.data_type.clone();
                    (BoundColumnRef { span, column }.into(), data_type)
                }
            }
            ResolvedRef::InternalColumn {
                table_index,
                column,
            } => {
                // Add the column to the table where it is first bound; later
                // references to it are the column added.
                let column = self.bind_context.add_internal_column_binding(
                    &InternalColumnBinding {
                        database_name: None,
                        table_name: None,
                        internal_column: column,
                    },
                    self.metadata.clone(),
                    Some(table_index),
                    true,
                )?;
                if let Some(scope) = &mut self.bind_context.grouping_key_scope {
                    scope.input_columns.insert(column.index);
                }
                self.check_grouping_column(span, &column)?;
                let data_type = *column.data_type.clone();
                (BoundColumnRef { span, column }.into(), data_type)
            }
            ResolvedRef::Items(items) => {
                if let Some(result) = self.resolve_masking_where_item(span, &items) {
                    return result;
                }
                let scalar = self.bind_select_items(span, column_ref, &items, values)?;
                let data_type = scalar.data_type().into_owned();
                (scalar, data_type)
            }
        };

        Ok(Box::new((scalar, data_type)))
    }

    /// In a SELECT WHERE that uses unmasked values, a reference to SELECT
    /// items stands for the expression of the first of them, bound in place,
    /// see `Binder::bind_select_where`.
    fn resolve_masking_where_item(
        &mut self,
        span: Span,
        items: &[SelectItemId],
    ) -> Option<Result<Box<(ScalarExpr, DataType)>>> {
        let (arena, roots) = self.masking_where_aliases?;
        let (item, root) = items
            .iter()
            .find_map(|item| roots.iter().find(|(id, _)| id == item).copied())?;
        if self.resolving_masking_where_aliases.contains(&item) {
            return Some(Err(
                ErrorCode::SemanticError("Recursive WHERE alias").set_span(span)
            ));
        }
        self.resolving_masking_where_aliases.push(item);
        let result = self.resolve_checked_core(arena, root);
        self.resolving_masking_where_aliases.pop();
        Some(result)
    }
}
