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
use databend_common_catalog::plan as cplan;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_sql as sql;
use databend_common_sql::ColumnEntry;
use databend_common_sql::ScalarBinder;
use databend_common_sql::plans::RefreshSelection;
use databend_common_sql::plans::ScalarExpr;

use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

/// Returns `true` when `selection` is a pure physical `segment_location = '...'` or
/// `block_location = '...'` selector rather than a data-dependent table-column predicate.
pub(crate) fn is_pure_location_refresh_selection(
    ctx: &Arc<QueryContext>,
    table: &dyn Table,
    location_selection: &Option<RefreshSelection>,
    selection: &Option<Expr>,
) -> Result<bool> {
    if selection.is_none() || location_selection.is_none() {
        return Ok(false);
    }
    let nc = sql::NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
    let Some(Expr::BinaryOp { left, right, .. }) = selection else {
        return Ok(true);
    };
    let schema = table.schema();
    let is_table_col = |e: &Expr| match e {
        Expr::ColumnRef { column, .. } if column.database.is_none() && column.table.is_none() => {
            matches!(
                &column.column,
                ColumnID::Name(id)
                    if schema
                        .column_with_name(&sql::normalize_identifier(id, &nc).name)
                        .is_some()
            )
        }
        _ => false,
    };
    Ok(!is_table_col(left) && !is_table_col(right))
}

/// Validates and binds a data-dependent `REFRESH ... WHERE <expr>` predicate against `table`,
/// rejecting subqueries, stage references, row-access-protected tables, and masked columns.
pub(crate) fn validate_refresh_data_predicate(
    ctx: &Arc<QueryContext>,
    table: &Arc<dyn Table>,
    expr: &Expr,
) -> Result<ScalarExpr> {
    struct RefreshPredicateAstGuard;

    impl Visitor for RefreshPredicateAstGuard {
        type Error = ErrorCode;
        type Break = ();

        fn visit_expr(&mut self, expr: &Expr) -> Result<VisitControl<Self::Break>> {
            match expr {
                Expr::Exists { .. }
                | Expr::Subquery { .. }
                | Expr::InSubquery { .. }
                | Expr::LikeSubquery { .. }
                | Expr::StageLocation { .. } => Err(ErrorCode::BadArguments(
                    "Subqueries and stage references are not supported in REFRESH WHERE predicates",
                )),
                _ => Ok(VisitControl::Continue),
            }
        }
    }

    let mut guard = RefreshPredicateAstGuard;
    let _ = expr.walk(&mut guard)?;

    let table_meta = &table.get_table_info().meta;
    if table_meta.row_access_policy_columns_ids.is_some() || table_meta.row_access_policy.is_some()
    {
        return Err(ErrorCode::PermissionDenied(
            "Filtered REFRESH with a data predicate is not allowed on tables protected by a row access policy",
        ));
    }

    let nc = sql::NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
    let (mut bctx, meta) = sql::bind_table(table.clone())?;
    let mut binder = ScalarBinder::new(&mut bctx, ctx.clone(), &nc, meta.clone(), &[]);
    binder.without_masking_policy();
    let (scalar, _) = binder.bind(expr)?;

    if !table_meta.column_mask_policy_columns_ids.is_empty() {
        let schema = table.schema_with_stream();
        // `Metadata::add_table` assigns `path_indices[0]` sequentially across non-`Virtual`
        // top-level fields, and assigns later tuple leaves distinct `ColumnId`s from the
        // containing top-level `TableField::column_id()` stored in `column_mask_policy_columns_ids`.
        let non_virtual_top_fields: Vec<_> = schema
            .fields()
            .iter()
            .filter(|f| !matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_))))
            .collect();
        let mut masked_col_names: HashMap<ColumnId, String> = HashMap::new();
        for field in schema.fields() {
            if table_meta
                .column_mask_policy_columns_ids
                .contains_key(&field.column_id())
            {
                masked_col_names.insert(field.column_id(), field.name().clone());
                for leaf_id in field.leaf_column_ids() {
                    masked_col_names.insert(leaf_id, field.name().clone());
                }
            }
        }
        // Defensively propagate masking provenance across any STORED computed columns
        // (e.g. if a policy was attached directly via low-level catalog APIs).
        loop {
            let mut progressed = false;
            for field in schema.fields() {
                if masked_col_names.contains_key(&field.column_id()) {
                    continue;
                }
                let Some(ComputedExpr::Stored(stored_sql)) = field.computed_expr() else {
                    continue;
                };
                let masked_source = match sql::parse_computed_table_field_index_expr(
                    ctx.clone(),
                    &schema,
                    stored_sql,
                ) {
                    Ok(dep_expr) => dep_expr
                        .column_refs()
                        .keys()
                        .filter_map(|&idx| schema.fields().get(idx))
                        .find_map(|input| masked_col_names.get(&input.column_id()).cloned()),
                    Err(_) => Some(field.name().clone()),
                };
                if let Some(source_name) = masked_source {
                    masked_col_names.insert(field.column_id(), source_name.clone());
                    for leaf_id in field.leaf_column_ids() {
                        masked_col_names.insert(leaf_id, source_name.clone());
                    }
                    progressed = true;
                }
            }
            if !progressed {
                break;
            }
        }

        let meta_guard = meta.read();
        for col_idx in scalar.used_columns() {
            match meta_guard.column(col_idx) {
                ColumnEntry::BaseTableColumn(base) => {
                    let masked_name = base
                        .path_indices
                        .as_ref()
                        .and_then(|indices| indices.first())
                        .and_then(|&top_idx| non_virtual_top_fields.get(top_idx))
                        .and_then(|top_field| masked_col_names.get(&top_field.column_id()))
                        .map(String::as_str)
                        .or_else(|| masked_col_names.get(&base.column_id).map(String::as_str))
                        .or_else(|| {
                            table_meta
                                .column_mask_policy_columns_ids
                                .contains_key(&base.column_id)
                                .then_some(base.column_name.as_str())
                        });
                    if let Some(col_name) = masked_name {
                        return Err(ErrorCode::PermissionDenied(format!(
                            "Filtered REFRESH with a data predicate cannot reference column '{}' protected by a masking policy",
                            col_name
                        )));
                    }
                }
                ColumnEntry::VirtualColumn(vc) => {
                    let masked_name = masked_col_names
                        .get(&vc.source_column_id)
                        .map(String::as_str)
                        .or_else(|| {
                            table_meta
                                .column_mask_policy_columns_ids
                                .contains_key(&vc.source_column_id)
                                .then_some(vc.column_name.as_str())
                        });
                    if let Some(col_name) = masked_name {
                        return Err(ErrorCode::PermissionDenied(format!(
                            "Filtered REFRESH with a data predicate cannot reference column '{}' protected by a masking policy",
                            col_name
                        )));
                    }
                }
                _ => {}
            }
        }
    }

    Ok(scalar)
}

/// Resolves an optional `REFRESH ... WHERE <expr>` filter against `table`.
///
/// Disambiguates pseudo-columns (`segment_location = '...'` / `block_location = '...'`)
/// from real table columns of the same name, and compiles general boolean filter predicates
/// into `PushDownInfo` for `FusePruner` across Stored Columns, Indexes, and Virtual Columns.
pub(super) fn resolve_refresh_filter(
    ctx: &Arc<QueryContext>,
    table: &Arc<dyn Table>,
    location_selection: &Option<RefreshSelection>,
    selection: &Option<Expr>,
) -> Result<(Option<RefreshSelection>, Option<cplan::PushDownInfo>)> {
    if location_selection.is_none() && selection.is_none() {
        return Ok((None, None));
    }

    let is_pure_loc =
        is_pure_location_refresh_selection(ctx, table.as_ref(), location_selection, selection)?;
    let loc_sel = if is_pure_loc {
        location_selection.clone()
    } else {
        None
    };

    let push_down = if loc_sel.is_none()
        && let Some(expr) = selection
    {
        let scalar = validate_refresh_data_predicate(ctx, table, expr)?;
        let e = scalar.as_expr_with(&|c| c.column_name.clone())?;
        let f = sql::executor::cast_expr_to_non_null_boolean(e)?;
        let inv = databend_common_functions::local_fn!("not").call(vec![f.clone()])?;
        let filters = cplan::Filters {
            filter: f.as_remote_expr(),
            inverted_filter: inv.as_remote_expr(),
        };
        Some(cplan::PushDownInfo {
            filters: Some(filters),
            ..Default::default()
        })
    } else {
        None
    };

    Ok((loc_sel, push_down))
}
