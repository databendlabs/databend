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

use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_exception::Result;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchemaRef;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::util::extract_leveled_strings;

pub(super) struct ColumnsScanPlan {
    pub needed_cols: Vec<bool>,
    pub projection_empty: bool,
    pub pushed_limit: Option<usize>,
    pub safe_limit: Option<usize>,
    pub table_only_filter: bool,
    pub db_names: Vec<String>,
    pub table_names: BTreeSet<String>,
    pub filter_expr: Option<Expr<String>>,
}

impl ColumnsScanPlan {
    pub fn parse(
        schema: &TableSchemaRef,
        func_ctx: &FunctionContext,
        push_downs: &Option<PushDownInfo>,
    ) -> Result<Self> {
        let num_fields = schema.fields().len();
        let mut needed_cols = vec![true; num_fields];
        let mut projection_empty = false;
        let mut pushed_limit = None;
        let mut safe_limit = None;
        let mut table_only_filter = true;
        let mut db_names = Vec::new();
        let mut table_names = BTreeSet::new();
        let mut filter_expr = None;

        if let Some(pd) = push_downs {
            if let Some(Projection::Columns(indices)) = pd.projection.as_ref() {
                needed_cols.fill(false);
                for &idx in indices {
                    if idx < num_fields {
                        needed_cols[idx] = true;
                    }
                }
                projection_empty = indices.is_empty();
            }

            if pd.secure_filters.is_none()
                && pd.prewhere.is_none()
                && pd.order_by.is_empty()
                && pd.sample.is_none()
            {
                pushed_limit = pd.limit;
                if pd.filters.is_none() {
                    safe_limit = pd.limit;
                }
            }

            if let Some(filter) = pd.filters.as_ref().map(|f| &f.filter) {
                let expr = filter.as_expr(&BUILTIN_FUNCTIONS);
                table_only_filter = expr
                    .column_refs()
                    .keys()
                    .all(|col| matches!(col.as_str(), "database" | "table"));
                let (dbs, tbls) = extract_leveled_strings(&expr, &["database", "table"], func_ctx)?;
                db_names = dbs;
                table_names.extend(tbls);
                filter_expr = Some(expr);
            }
        }

        Ok(Self {
            needed_cols,
            projection_empty,
            pushed_limit,
            safe_limit,
            table_only_filter,
            db_names,
            table_names,
            filter_expr,
        })
    }
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::Filters;
    use databend_common_expression::RemoteExpr;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::DataType;

    use super::*;
    use crate::columns_table::ColumnsTable;

    #[test]
    fn test_columns_scan_plan_projection_and_limits() -> Result<()> {
        let schema = ColumnsTable::schema();
        let func_ctx = FunctionContext::default();
        let name_idx = schema.index_of("name")?;

        let pd = PushDownInfo {
            projection: Some(Projection::Columns(vec![name_idx])),
            limit: Some(100),
            ..Default::default()
        };
        let plan = ColumnsScanPlan::parse(&schema, &func_ctx, &Some(pd))?;
        assert!(!plan.projection_empty);
        assert_eq!(plan.pushed_limit, Some(100));
        assert_eq!(plan.safe_limit, Some(100));
        assert!(plan.table_only_filter);
        assert!(plan.needed_cols[name_idx]);
        assert_eq!(plan.needed_cols.iter().filter(|&&b| b).count(), 1);

        let pd_filtered = PushDownInfo {
            projection: Some(Projection::Columns(vec![])),
            limit: Some(100),
            filters: Some(Filters {
                filter: RemoteExpr::ColumnRef {
                    span: None,
                    id: "name".to_string(),
                    data_type: DataType::Boolean,
                    display_name: "name".to_string(),
                },
                inverted_filter: RemoteExpr::Constant {
                    span: None,
                    scalar: Scalar::Boolean(false),
                    data_type: DataType::Boolean,
                },
            }),
            ..Default::default()
        };
        let filtered = ColumnsScanPlan::parse(&schema, &func_ctx, &Some(pd_filtered))?;
        assert!(filtered.projection_empty);
        assert_eq!(filtered.pushed_limit, Some(100));
        assert_eq!(filtered.safe_limit, None);
        assert!(!filtered.table_only_filter);
        Ok(())
    }
}
