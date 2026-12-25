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

use std::sync::Arc;

use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::Expr;
use databend_common_catalog::plan as cplan;
use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_sql as sql;
use databend_common_sql::plans::RefreshSelection;

use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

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

    let nc = sql::NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
    let loc_sel = location_selection.clone().filter(|_| {
        let Some(Expr::BinaryOp { left, right, .. }) = selection else {
            return true;
        };
        let is_table_col = |e: &Expr| match e {
            Expr::ColumnRef { column, .. }
                if column.database.is_none() && column.table.is_none() =>
            {
                matches!(
                    &column.column,
                    ColumnID::Name(id)
                        if table
                            .schema()
                            .column_with_name(&sql::normalize_identifier(id, &nc).name)
                            .is_some()
                )
            }
            _ => false,
        };
        !is_table_col(left) && !is_table_col(right)
    });

    let push_down = if loc_sel.is_none()
        && let Some(expr) = selection
    {
        let (mut bctx, meta) = sql::bind_table(table.clone())?;
        let mut tc = sql::TypeChecker::try_create(&mut bctx, ctx.clone(), &nc, meta, &[], true)?;
        let (scalar, _) = *tc.resolve(expr)?;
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
