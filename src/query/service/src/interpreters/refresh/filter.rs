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

use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::Expr;
use databend_common_ast::visit::VisitControl;
use databend_common_ast::visit::Visitor;
use databend_common_ast::visit::Walk;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::TableField;
use databend_common_sql::ColumnEntry;
use databend_common_sql::NameResolutionContext;
use databend_common_sql::ScalarBinder;
use databend_common_sql::bind_table;
use databend_common_sql::normalize_identifier;
use databend_common_sql::parse_computed_table_field_index_expr;
use databend_common_sql::plans::RefreshSelection;
use databend_common_sql::plans::ScalarExpr;

use crate::interpreters::common::table_maintenance::scalar_to_push_down;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

pub(crate) fn is_pure_location_refresh_selection(
    ctx: &Arc<QueryContext>,
    table: &dyn Table,
    location_selection: &Option<RefreshSelection>,
    selection: &Option<Expr>,
) -> Result<bool> {
    let (Some(_), Some(selection)) = (location_selection, selection) else {
        return Ok(false);
    };
    let Expr::BinaryOp { left, right, .. } = selection else {
        return Ok(true);
    };
    let name_ctx = NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
    let schema = table.schema();
    let references_table_column = |expr: &Expr| match expr {
        Expr::ColumnRef { column, .. } if column.database.is_none() && column.table.is_none() => {
            matches!(
                &column.column,
                ColumnID::Name(ident)
                    if schema
                        .column_with_name(&normalize_identifier(ident, &name_ctx).name)
                        .is_some()
            )
        }
        _ => false,
    };
    Ok(!references_table_column(left) && !references_table_column(right))
}

pub(crate) fn validate_refresh_data_predicate(
    ctx: &Arc<QueryContext>,
    table: &Arc<dyn Table>,
    expr: &Expr,
) -> Result<ScalarExpr> {
    struct PredicateGuard;
    impl Visitor for PredicateGuard {
        type Error = ErrorCode;
        type Break = ();

        fn visit_expr(&mut self, expr: &Expr) -> Result<VisitControl<()>> {
            if matches!(
                expr,
                Expr::Exists { .. }
                    | Expr::Subquery { .. }
                    | Expr::InSubquery { .. }
                    | Expr::LikeSubquery { .. }
                    | Expr::StageLocation { .. }
            ) {
                return Err(ErrorCode::BadArguments(
                    "Subqueries and stage references are not supported in REFRESH WHERE predicates",
                ));
            }
            Ok(VisitControl::Continue)
        }
    }
    let _ = expr.walk(&mut PredicateGuard)?;

    let table_meta = &table.get_table_info().meta;
    if table_meta.row_access_policy_columns_ids.is_some() || table_meta.row_access_policy.is_some()
    {
        return Err(ErrorCode::PermissionDenied(
            "Filtered REFRESH with a data predicate is not allowed on tables protected by a row access policy",
        ));
    }

    let name_ctx = NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
    let (mut bind_context, metadata) = bind_table(table.clone())?;
    let mut binder = ScalarBinder::new(
        &mut bind_context,
        ctx.clone(),
        &name_ctx,
        metadata.clone(),
        &[],
    );
    binder.without_masking_policy();
    let (scalar, _) = binder.bind(expr)?;

    let masked_column_ids = &table_meta.column_mask_policy_columns_ids;
    if masked_column_ids.is_empty() {
        return Ok(scalar);
    }

    let schema = table.schema_with_stream();
    let non_virtual_fields: Vec<_> = schema
        .fields()
        .iter()
        .filter(|field| !matches!(field.computed_expr(), Some(ComputedExpr::Virtual(_))))
        .collect();
    let mut masked_columns: HashMap<ColumnId, String> = HashMap::new();
    let mark_field = |map: &mut HashMap<ColumnId, String>, field: &TableField, name: &str| {
        map.insert(field.column_id(), name.to_string());
        for leaf in field.leaf_column_ids() {
            map.insert(leaf, name.to_string());
        }
    };
    for field in schema.fields() {
        if masked_column_ids.contains_key(&field.column_id()) {
            mark_field(&mut masked_columns, field, field.name());
        }
    }
    loop {
        let mut changed = false;
        for field in schema.fields() {
            if masked_columns.contains_key(&field.column_id()) {
                continue;
            }
            let Some(ComputedExpr::Stored(stored_sql)) = field.computed_expr() else {
                continue;
            };
            let masked_source =
                parse_computed_table_field_index_expr(ctx.clone(), &schema, stored_sql)
                    .map_or_else(
                        |_| Some(field.name().clone()),
                        |dep| {
                            dep.column_refs()
                                .keys()
                                .filter_map(|&idx| schema.fields().get(idx))
                                .find_map(|input| masked_columns.get(&input.column_id()).cloned())
                        },
                    );
            if let Some(name) = masked_source {
                mark_field(&mut masked_columns, field, &name);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }

    let find_masked = |id: ColumnId, fallback: &str| {
        masked_columns.get(&id).cloned().or_else(|| {
            masked_column_ids
                .contains_key(&id)
                .then(|| fallback.to_string())
        })
    };
    let metadata_guard = metadata.read();
    for col_idx in scalar.used_columns() {
        let masked_name = match metadata_guard.column(col_idx) {
            ColumnEntry::BaseTableColumn(col) => col
                .path_indices
                .as_ref()
                .and_then(|path| path.first())
                .and_then(|&idx| non_virtual_fields.get(idx))
                .and_then(|field| masked_columns.get(&field.column_id()).cloned())
                .or_else(|| find_masked(col.column_id, &col.column_name)),
            ColumnEntry::VirtualColumn(vc) => find_masked(vc.source_column_id, &vc.column_name),
            _ => None,
        };
        if let Some(col_name) = masked_name {
            return Err(ErrorCode::PermissionDenied(format!(
                "Filtered REFRESH with a data predicate cannot reference column '{col_name}' protected by a masking policy"
            )));
        }
    }
    Ok(scalar)
}

pub(super) fn resolve_refresh_filter(
    ctx: &Arc<QueryContext>,
    table: &Arc<dyn Table>,
    location_selection: &Option<RefreshSelection>,
    selection: &Option<Expr>,
) -> Result<(Option<RefreshSelection>, Option<PushDownInfo>)> {
    if is_pure_location_refresh_selection(ctx, table.as_ref(), location_selection, selection)? {
        return Ok((location_selection.clone(), None));
    }
    let Some(expr) = selection else {
        return Ok((None, None));
    };
    let scalar = validate_refresh_data_predicate(ctx, table, expr)?;
    Ok((None, Some(scalar_to_push_down(&scalar)?)))
}
