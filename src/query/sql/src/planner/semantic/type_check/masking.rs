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

//! Masking policies, applied as definitions, see `definition.rs`: the body of
//! the policy is bound with its parameters standing for the columns of the
//! USING clause of the masked column, read unmasked.
//!
//! A column is identified by its symbol, never by name: the symbol of a base
//! column of a table is the column of the table, `(table_index, column_id)`,
//! in the metadata, whose table records the policy attached to the column and
//! the columns, by id, of its USING clause, and each of those is the input
//! column with the symbol of that column, or, for a virtual computed column,
//! its expression over the columns of the table, unmasked. A binding may name
//! a column as its table alias renames it, as in `FROM t AS u(x, y)`, which
//! changes nothing.

use std::sync::Arc;

use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::types::DataType;
use databend_common_functions::scalars::SANITIZE_NULLABLE;

use super::AstPool;
use super::TypeCheckAdapter;
use super::TypeChecker;
use super::definition::DefinitionArgument;
use super::definition::DefinitionSignature;
use super::resolve_names::ImplicitParam;
use crate::ColumnBinding;
use crate::ColumnEntry;
use crate::IndexType;
use crate::Metadata;
use crate::NameResolutionContext;
use crate::binder::missing_masking_policy_hint;
use crate::plans::ScalarExpr;

/// How the names of the body of a masking policy are normalized: a name is
/// case-insensitive, quoted or not, as the names of its parameters, which are
/// stored lowercase, see `CreateDatamaskReq::from`. The session that applies
/// a policy does not change what its body means.
pub(super) static MASKING_POLICY_NAMES: NameResolutionContext = NameResolutionContext {
    unquoted_ident_case_sensitive: false,
    quoted_ident_case_sensitive: false,
    deny_column_reference: false,
};

/// How the lambda parameters of the expression of a virtual computed column
/// are normalized where a masking policy reads it, see
/// `TypeChecker::masked_table_argument`: as the expression was normalized
/// when the column was created, see `parse_computed_expr_to_string`.
static COMPUTED_NAMES: NameResolutionContext = NameResolutionContext {
    unquoted_ident_case_sensitive: false,
    quoted_ident_case_sensitive: true,
    deny_column_reference: false,
};

/// The signature of a masking policy whose parameters are `params`, by name
/// as stored, lowercase, see `CreateDatamaskReq::from`.
pub(crate) fn masking_policy_signature(
    params: impl IntoIterator<Item = String>,
) -> DefinitionSignature {
    DefinitionSignature::new(
        "masking policy",
        params.into_iter().collect(),
        &MASKING_POLICY_NAMES,
    )
}

/// The masking policy attached to a base column of a table, as the metadata
/// of the table records it.
pub(crate) struct ColumnMaskingPolicy {
    policy_id: u64,
    /// The table of the query the column is of.
    table_index: IndexType,
    /// The columns of the table, by id, that the parameters of the policy
    /// stand for, in the order of the parameters, the masked column first.
    using_columns: Vec<ColumnId>,
    /// Whether a SELECT WHERE reads the column unmasked, see
    /// `Binder::bind_select_where`.
    pub(crate) unmasked_in_where: bool,
    missing_policy_hint: String,
}

/// The masking policy attached to the column `symbol`, if it is a base column
/// of a table, not a field inside one, that has one. A derived column is
/// computed from columns that are masked where it is computed.
pub(crate) fn column_masking_policy(
    metadata: &Metadata,
    dialect: Dialect,
    symbol: crate::Symbol,
) -> Option<ColumnMaskingPolicy> {
    let ColumnEntry::BaseTableColumn(column) = metadata.columns().get(symbol.as_usize())? else {
        return None;
    };
    if column.path_indices.is_some() {
        return None;
    }
    let table_entry = metadata.tables().get(column.table_index)?;
    let table = table_entry.table();
    let table_meta = &table.get_table_info().meta;
    let policy = table_meta
        .column_mask_policy_columns_ids
        .get(&column.column_id)?;
    Some(ColumnMaskingPolicy {
        policy_id: policy.policy_id,
        table_index: column.table_index,
        using_columns: policy.columns_ids.clone(),
        unmasked_in_where: table_meta
            .masking_where_use_unmasked_value
            .contains(&column.column_id),
        missing_policy_hint: missing_masking_policy_hint(
            dialect,
            table_entry.database(),
            table_entry.name(),
            &column.column_name,
            policy.policy_id,
        ),
    })
}

impl<'a, A> TypeChecker<'a, A>
where A: TypeCheckAdapter
{
    /// `column` masked by `policy`, the masking policy attached to it, see
    /// `column_masking_policy`, or `None` if the masking feature is not
    /// enabled.
    pub(crate) fn apply_masking_policy(
        &mut self,
        column: &ColumnBinding,
        policy: ColumnMaskingPolicy,
    ) -> Result<Option<Box<(ScalarExpr, DataType)>>> {
        let policy_id = policy.policy_id;
        let Some(cached) = self
            .adapter
            .resolve_data_mask_policy(policy_id)
            .map_err(|err| {
                let policy_missing = err.code() == ErrorCode::UNKNOWN_MASK_POLICY;
                let err = ErrorCode::UnknownMaskPolicy(format!(
                    "Failed to load masking policy (id: {policy_id}) for column '{}': {err}. Query denied to prevent potential data leakage. Please verify the policy still exists and meta service is available",
                    column.column_name
                ));
                if policy_missing {
                    err.add_message_back(&policy.missing_policy_hint)
                } else {
                    err
                }
            })?
        else {
            return Ok(None);
        };
        if policy.using_columns.len() < cached.args.len() {
            return Err(ErrorCode::Internal(format!(
                "Masking policy metadata is corrupted: policy requires {} parameters, \
                 but only {} columns are configured in USING clause. \
                 Please drop and recreate the masking policy attachment.",
                cached.args.len(),
                policy.using_columns.len()
            )));
        }
        // A snapshot read by Time Travel may predate a column the policy reads: the column it
        // masks cannot be masked, so it is not read. Only the current table names the column.
        let missing = {
            let metadata = self.metadata.read();
            let table = metadata.table(policy.table_index);
            let schema = table.table().schema();
            policy.using_columns[..cached.args.len()]
                .iter()
                .find(|id| schema.field_of_column_id(**id).is_err())
                .map(|id| {
                    (
                        *id,
                        table.catalog().to_string(),
                        table.database().to_string(),
                        table.name().to_string(),
                    )
                })
        };
        if let Some((missing, catalog, database, table)) = missing {
            let current = self
                .adapter
                .current_table_schema(&catalog, &database, &table)?;
            return Err(ErrorCode::IllegalReference(format!(
                "Cannot read table '{database}'.'{table}': the masking policy of column '{}' \
                 reads column '{}', which does not exist in the snapshot being read",
                column.column_name,
                current.field_of_column_id(missing)?.name()
            )));
        }
        // Parameter names are normalized to lowercase when the policy is
        // created, see `data_mask.rs`. The body of a policy created with the
        // compatible syntax may name the columns of the masked table, which
        // are normalized as the session does, as they were when the body was
        // resolved where the policy was applied.
        let ast_pool = AstPool::new();
        let mut signature =
            masking_policy_signature(cached.args.iter().map(|(name, _)| name.clone()));
        if !cached.strict {
            signature = signature.with_implicit_params(self.session_names.clone());
        }
        let definition = self.lower_definition(&ast_pool, &cached.expr, signature)?;
        let mut arguments = Vec::with_capacity(policy.using_columns.len());
        for column_id in &policy.using_columns[..cached.args.len()] {
            let argument = self.masked_table_argument(policy.table_index, *column_id, &mut vec![]);
            arguments.push(argument);
        }
        for param in definition.implicit_params() {
            let argument = self
                .masked_table_column(policy.table_index, param)
                .and_then(|column_id| {
                    self.masked_table_argument(policy.table_index, column_id, &mut vec![])
                });
            arguments.push(argument);
        }
        let (scalar, data_type) = *self.apply_definition(&definition, arguments)?;
        self.sanitize_masked_value(scalar, data_type).map(Some)
    }

    /// The value of a masking policy, in `__sanitize_nullable`: the rows it does not show may
    /// still hold the value of the masked column, as in `CASE WHEN .. THEN val ELSE .. END`.
    ///
    /// A policy that folds to a column or a constant, as `CASE WHEN current_role() IN (..)`
    /// does, hides nothing in any row, and is left as it is, so that the column keeps its
    /// index pruning.
    fn sanitize_masked_value(
        &self,
        scalar: ScalarExpr,
        data_type: DataType,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        if matches!(
            scalar,
            ScalarExpr::BoundColumnRef(_) | ScalarExpr::ConstantExpr(_)
        ) {
            return Ok(Box::new((scalar, data_type)));
        }
        self.resolve_scalar_function_call(None, SANITIZE_NULLABLE, vec![], vec![scalar])
    }

    /// What a parameter of a policy that stands for the column `column_id`
    /// of the masked table `table_index` is, unmasked: the input column, or,
    /// for a virtual computed column, which no input reads as it is, its
    /// expression, whose names are the columns of the table, read unmasked
    /// as well. `expanding` are the virtual computed columns whose
    /// expressions this one is in.
    fn masked_table_argument(
        &mut self,
        table_index: IndexType,
        column_id: ColumnId,
        expanding: &mut Vec<ColumnId>,
    ) -> Result<DefinitionArgument> {
        let virtual_expr = {
            let metadata = self.metadata.read();
            metadata
                .columns_by_table_index(table_index)
                .find_map(|column| match column {
                    ColumnEntry::BaseTableColumn(column)
                        if column.column_id == column_id && column.path_indices.is_none() =>
                    {
                        Some((
                            column.column_name.clone(),
                            DataType::from(&column.data_type),
                            column.virtual_expr.clone()?,
                        ))
                    }
                    _ => None,
                })
        };
        let Some((name, declared_type, expr)) = virtual_expr else {
            return self
                .resolve_input_column(table_index, column_id)
                .map(DefinitionArgument::Column);
        };
        if expanding.contains(&column_id) {
            return Err(ErrorCode::SemanticError(format!(
                "virtual computed column {name} that a masking policy reads depends on itself"
            )));
        }
        // The expression is applied as a compatible definition with no
        // parameters of its own: each of its names is a column of the table,
        // normalized as the session does, as where a query reads the column.
        let tokens = tokenize_sql(&expr)?;
        let body = parse_expr(&tokens, self.dialect)?;
        let ast_pool = AstPool::new();
        let signature =
            DefinitionSignature::new("virtual computed column", Arc::from([]), &COMPUTED_NAMES)
                .with_implicit_params(self.session_names.clone());
        let definition = self.lower_definition(&ast_pool, &body, signature)?;
        expanding.push(column_id);
        let mut arguments = Vec::with_capacity(definition.implicit_params().len());
        for param in definition.implicit_params() {
            let argument = self
                .masked_table_column(table_index, param)
                .and_then(|column_id| {
                    self.masked_table_argument(table_index, column_id, expanding)
                });
            arguments.push(argument);
        }
        expanding.pop();
        self.apply_definition(&definition, arguments)
            .map(|resolved| {
                DefinitionArgument::Expr(Box::new(
                    crate::binder::widen_virtual_expr_to_declared_type(*resolved, &declared_type),
                ))
            })
    }

    /// The column of the masked table `table_index` that `param`, an implicit
    /// parameter of a compatible policy, names: the column of its name, of
    /// the table if it names one, by the name of the table, not of an alias of
    /// it in the query, nor of another table. Names compare as written,
    /// normalized as the session does.
    fn masked_table_column(
        &self,
        table_index: IndexType,
        param: &ImplicitParam,
    ) -> Result<ColumnId> {
        let metadata = self.metadata.read();
        let table_entry = metadata.table(table_index);
        let written = [param.database.as_deref(), param.table.as_deref()]
            .into_iter()
            .flatten()
            .chain([param.name.as_str()])
            .collect::<Vec<_>>()
            .join(".");
        let table_matches = param
            .table
            .as_ref()
            .is_none_or(|table| table == table_entry.name())
            && param
                .database
                .as_ref()
                .is_none_or(|database| database == table_entry.database());
        let field = table_matches
            .then(|| {
                table_entry
                    .table()
                    .schema()
                    .fields()
                    .iter()
                    .find(|field| field.name == param.name)
                    .map(|field| field.column_id)
            })
            .flatten();
        field.ok_or_else(|| {
            ErrorCode::SemanticError(format!(
                "column {written} in the body of masking policy is no column of table {}",
                table_entry.name()
            ))
        })
    }

    /// The input column that is the column `column_id` of the table
    /// `table_index` of the query: the column of this context, or of the
    /// nearest enclosing one, whose symbol is that column. A column that no
    /// input has, or a virtual computed one, which is no column of the
    /// table read as it is, is an error.
    fn resolve_input_column(
        &self,
        table_index: IndexType,
        column_id: ColumnId,
    ) -> Result<ColumnBinding> {
        let (symbol, name) = {
            let metadata = self.metadata.read();
            metadata
                .columns_by_table_index(table_index)
                .find_map(|column| match column {
                    ColumnEntry::BaseTableColumn(column)
                        if column.column_id == column_id && column.path_indices.is_none() =>
                    {
                        Some((column.column_index, column.column_name.clone()))
                    }
                    _ => None,
                })
                .ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "column {column_id} of table {table_index} that a masking policy reads is not in the metadata"
                    ))
                })?
        };
        let column = std::iter::successors(Some(&*self.bind_context), |context| {
            context.parent.as_deref()
        })
        .find_map(|context| {
            context
                .all_column_bindings()
                .iter()
                .find(|column| column.index == symbol)
        })
        .ok_or_else(|| {
            ErrorCode::SemanticError(format!(
                "column {name} that a masking policy reads is not an input of the query"
            ))
        })?;
        if column.virtual_expr.is_some() {
            return Err(ErrorCode::SemanticError(format!(
                "column {name} that a masking policy reads is a virtual computed column"
            )));
        }
        Ok(column.clone())
    }
}
