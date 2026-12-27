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
use databend_common_ast::ast::*;
use databend_common_ast::visit::*;
use databend_common_catalog::plan as cplan;
use databend_common_catalog::table::Table;
use databend_common_exception::*;
use databend_common_expression::*;
use databend_common_sql as sql;
use databend_common_sql::ColumnEntry;
use databend_common_sql::ScalarBinder;
use databend_common_sql::plans::RefreshSelection;
use databend_common_sql::plans::ScalarExpr;

use crate::sessions::*;

pub(crate) fn is_pure_location_refresh_selection(
    ctx: &Arc<QueryContext>,
    table: &dyn Table,
    loc_sel: &Option<RefreshSelection>,
    sel: &Option<Expr>,
) -> Result<bool> {
    let (Some(_), Some(sel)) = (loc_sel, sel) else {
        return Ok(false);
    };
    let Expr::BinaryOp { left, right, .. } = sel else {
        return Ok(true);
    };
    let nc = sql::NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
    let schema = table.schema();
    let is_col = |e: &Expr| match e {
        Expr::ColumnRef { column: c, .. } if c.database.is_none() && c.table.is_none() => {
            matches!(&c.column, ColumnID::Name(id) if schema.column_with_name(&sql::normalize_identifier(id, &nc).name).is_some())
        }
        _ => false,
    };
    Ok(!is_col(left) && !is_col(right))
}

pub(crate) fn validate_refresh_data_predicate(
    ctx: &Arc<QueryContext>,
    table: &Arc<dyn Table>,
    expr: &Expr,
) -> Result<ScalarExpr> {
    struct AstGuard;
    impl Visitor for AstGuard {
        type Error = ErrorCode;
        type Break = ();
        fn visit_expr(&mut self, e: &Expr) -> Result<VisitControl<()>> {
            if matches!(
                e,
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
    let _ = expr.walk(&mut AstGuard)?;

    let tm = &table.get_table_info().meta;
    if tm.row_access_policy_columns_ids.is_some() || tm.row_access_policy.is_some() {
        return Err(ErrorCode::PermissionDenied(
            "Filtered REFRESH with a data predicate is not allowed on tables protected by a row access policy",
        ));
    }

    let nc = sql::NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
    let (mut bctx, meta) = sql::bind_table(table.clone())?;
    let mut binder = ScalarBinder::new(&mut bctx, ctx.clone(), &nc, meta.clone(), &[]);
    binder.without_masking_policy();
    let (scalar, _) = binder.bind(expr)?;

    let mask_ids = &tm.column_mask_policy_columns_ids;
    if mask_ids.is_empty() {
        return Ok(scalar);
    }

    let schema = table.schema_with_stream();
    let non_virtual_top: Vec<_> = schema
        .fields()
        .iter()
        .filter(|f| !matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_))))
        .collect();
    let mut masked: HashMap<ColumnId, String> = HashMap::new();
    fn mark(m: &mut HashMap<ColumnId, String>, f: &TableField, name: &str) {
        m.insert(f.column_id(), name.into());
        for leaf in f.leaf_column_ids() {
            m.insert(leaf, name.into());
        }
    }
    for f in schema.fields() {
        if mask_ids.contains_key(&f.column_id()) {
            mark(&mut masked, f, f.name());
        }
    }
    loop {
        let mut changed = false;
        for f in schema.fields() {
            if masked.contains_key(&f.column_id()) {
                continue;
            }
            let Some(ComputedExpr::Stored(stored_sql)) = f.computed_expr() else {
                continue;
            };
            let src = sql::parse_computed_table_field_index_expr(ctx.clone(), &schema, stored_sql)
                .map_or_else(
                    |_| Some(f.name().clone()),
                    |dep| {
                        dep.column_refs()
                            .keys()
                            .filter_map(|&i| schema.fields().get(i))
                            .find_map(|inp| masked.get(&inp.column_id()).cloned())
                    },
                );
            if let Some(name) = src {
                mark(&mut masked, f, &name);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }

    let hit_id = |id: ColumnId, fb: &str| {
        masked
            .get(&id)
            .cloned()
            .or_else(|| mask_ids.contains_key(&id).then(|| fb.to_string()))
    };
    let mg = meta.read();
    for col_idx in scalar.used_columns() {
        let hit = match mg.column(col_idx) {
            ColumnEntry::BaseTableColumn(b) => b
                .path_indices
                .as_ref()
                .and_then(|p| p.first())
                .and_then(|&i| non_virtual_top.get(i))
                .and_then(|f| masked.get(&f.column_id()).cloned())
                .or_else(|| hit_id(b.column_id, &b.column_name)),
            ColumnEntry::VirtualColumn(vc) => hit_id(vc.source_column_id, &vc.column_name),
            _ => None,
        };
        if let Some(col_name) = hit {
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
    loc_sel: &Option<RefreshSelection>,
    sel: &Option<Expr>,
) -> Result<(Option<RefreshSelection>, Option<cplan::PushDownInfo>)> {
    if is_pure_location_refresh_selection(ctx, table.as_ref(), loc_sel, sel)? {
        return Ok((loc_sel.clone(), None));
    }
    let Some(expr) = sel else {
        return Ok((None, None));
    };
    let scalar = validate_refresh_data_predicate(ctx, table, expr)?;
    let f = sql::executor::cast_expr_to_non_null_boolean(
        scalar.as_expr_with(&|c| c.column_name.clone())?,
    )?;
    let inv = databend_common_functions::local_fn!("not").call(vec![f.clone()])?;
    let filters = Some(cplan::Filters {
        filter: f.as_remote_expr(),
        inverted_filter: inv.as_remote_expr(),
    });
    let pd = cplan::PushDownInfo {
        filters,
        ..Default::default()
    };
    Ok((None, Some(pd)))
}
