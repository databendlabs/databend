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
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_exception::Result;
use databend_common_expression::Constant;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::filter_helper::FilterHelpers;
use databend_common_expression::type_check::check_number;
use databend_common_expression::type_check::check_string;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::schema::CatalogType;

use crate::util::extract_leveled_strings;

const STATS_COLUMN_NAMES: &[&str] = &[
    "num_rows",
    "data_size",
    "data_compressed_size",
    "index_size",
    "bloom_index_size",
    "ngram_index_size",
    "inverted_index_size",
    "vector_index_size",
    "virtual_column_size",
    "number_of_segments",
    "number_of_blocks",
];

/// `system.tables` columns derivable directly from an Iceberg catalog table-name listing without
/// downloading `metadata.json` (`created_on`, `updated_on`, `comment`, `table_option`, `owner`,
/// `total_columns`, and statistics columns require loading table metadata).
const ICEBERG_LIST_DERIVABLE_COLUMNS: &[&str] = &[
    "catalog",
    "database",
    "database_id",
    "name",
    "table_id",
    "engine",
    "engine_full",
    "cluster_by",
    "is_transient",
    "is_attach",
    "dropped_on",
    "table_type",
    "is_external",
    "storage_param",
    "view_query",
];

pub(super) struct TablesScanPlan {
    pub needed_cols: Vec<bool>,
    pub projection_empty: bool,
    pub only_get_name: bool,
    pub iceberg_metadata_free: bool,
    pub get_stats: bool,
    pub get_owner_field: bool,
    pub safe_limit: Option<usize>,
    pub catalog_names: Vec<String>,
    pub db_names: Vec<String>,
    pub table_names: BTreeSet<String>,
    pub table_ids: Vec<u64>,
    pub filter_expr: Option<Expr<String>>,
    external_show_tables_candidate: Option<(String, String)>,
}

impl TablesScanPlan {
    pub fn parse<const WITH_HISTORY: bool, const WITHOUT_VIEW: bool>(
        schema: &TableSchemaRef,
        func_ctx: &FunctionContext,
        push_downs: &Option<PushDownInfo>,
    ) -> Result<Self> {
        let num_fields = schema.fields().len();
        let mut needed_cols = vec![true; num_fields];
        let mut projection_empty = false;
        let mut only_get_name = false;

        let name_field_index = schema.index_of("name").ok();
        let owner_field_index = schema.index_of("owner").ok();
        let stats_field_indexes: HashSet<usize> = STATS_COLUMN_NAMES
            .iter()
            .filter_map(|col| schema.index_of(col).ok())
            .collect();

        let mut catalog_names = Vec::new();
        let mut db_names = Vec::new();
        let mut table_names = BTreeSet::new();
        let mut table_ids = Vec::new();
        let mut filter_expr = None;
        let mut safe_limit = None;
        let mut external_show_tables_candidate = None;

        if let Some(pd) = push_downs {
            if let Some(Projection::Columns(indices)) = pd.projection.as_ref() {
                needed_cols.fill(false);
                for &idx in indices {
                    if idx < num_fields {
                        needed_cols[idx] = true;
                    }
                }
                projection_empty = indices.is_empty();
                only_get_name = indices.len() == 1 && Some(indices[0]) == name_field_index;
            }

            if pd.filters.is_none()
                && pd.secure_filters.is_none()
                && pd.prewhere.is_none()
                && pd.order_by.is_empty()
                && pd.sample.is_none()
            {
                safe_limit = pd.limit;
            }

            if let Some(filter) = pd.filters.as_ref().map(|f| &f.filter) {
                let expr = filter.as_expr(&BUILTIN_FUNCTIONS);
                let leveled_results = FilterHelpers::find_leveled_eq_filters(
                    &expr,
                    &["catalog", "database", "name", "table_id"],
                    func_ctx,
                    &BUILTIN_FUNCTIONS,
                )?;

                for (i, scalars) in leveled_results.into_iter().enumerate() {
                    if i == 3 {
                        for r in scalars {
                            let data_type = r.as_ref().infer_data_type();
                            let e = Expr::Constant(Constant {
                                span: None,
                                scalar: r,
                                data_type,
                            });
                            if let Ok(id) =
                                check_number::<u64, usize>(None, func_ctx, e, &BUILTIN_FUNCTIONS)
                            {
                                table_ids.push(id);
                            }
                        }
                    } else {
                        for r in scalars {
                            let data_type = r.as_ref().infer_data_type();
                            let e = Expr::Constant(Constant {
                                span: None,
                                scalar: r,
                                data_type,
                            });
                            if let Ok(s) =
                                check_string::<usize>(None, func_ctx, e, &BUILTIN_FUNCTIONS)
                            {
                                match i {
                                    0 => catalog_names.push(s),
                                    1 => db_names.push(s),
                                    2 => {
                                        table_names.insert(s);
                                    }
                                    _ => unreachable!(),
                                }
                            }
                        }
                    }
                }
                filter_expr = Some(expr);
            }

            external_show_tables_candidate = Self::detect_external_show_tables::<
                WITH_HISTORY,
                WITHOUT_VIEW,
            >(schema, func_ctx, pd);
        }

        let get_owner_field = owner_field_index.is_some_and(|idx| needed_cols[idx]);
        let get_stats = WITHOUT_VIEW && stats_field_indexes.into_iter().any(|idx| needed_cols[idx]);
        let only_list_derivable_cols = schema.fields().iter().enumerate().all(|(idx, f)| {
            !needed_cols[idx] || ICEBERG_LIST_DERIVABLE_COLUMNS.contains(&f.name().as_str())
        });
        let iceberg_metadata_free = !WITH_HISTORY && WITHOUT_VIEW && only_list_derivable_cols;

        Ok(Self {
            needed_cols,
            projection_empty,
            only_get_name,
            iceberg_metadata_free,
            get_stats,
            get_owner_field,
            safe_limit,
            catalog_names,
            db_names,
            table_names,
            table_ids,
            filter_expr,
            external_show_tables_candidate,
        })
    }

    pub fn external_show_tables_target(
        &self,
        catalog: &Arc<dyn Catalog>,
    ) -> Option<(String, String)> {
        let (ctl_name, db_name) = self.external_show_tables_candidate.as_ref()?;
        if catalog.name() == *ctl_name
            && matches!(
                catalog.info().catalog_type(),
                CatalogType::Iceberg | CatalogType::Paimon
            )
        {
            Some((ctl_name.clone(), db_name.clone()))
        } else {
            None
        }
    }

    fn detect_external_show_tables<const WITH_HISTORY: bool, const WITHOUT_VIEW: bool>(
        schema: &TableSchemaRef,
        func_ctx: &FunctionContext,
        push_downs: &PushDownInfo,
    ) -> Option<(String, String)> {
        if WITH_HISTORY || !WITHOUT_VIEW {
            return None;
        }
        let Some(Projection::Columns(projection_indices)) = &push_downs.projection else {
            return None;
        };
        let show_fields: HashSet<usize> = schema
            .fields
            .iter()
            .enumerate()
            .filter_map(|(i, field)| match field.name().as_str() {
                "name" | "database" | "catalog" | "table_type" => Some(i),
                _ => None,
            })
            .collect();

        if projection_indices.len() != 4
            || !projection_indices
                .iter()
                .all(|idx| show_fields.contains(idx))
        {
            return None;
        }

        let filter = push_downs
            .filters
            .as_ref()?
            .filter
            .as_expr(&BUILTIN_FUNCTIONS);
        let (filtered_catalog_names, filtered_db_names) =
            extract_leveled_strings(&filter, &["catalog", "database"], func_ctx).ok()?;
        if filtered_catalog_names.len() == 1 && filtered_db_names.len() == 1 {
            Some((
                filtered_catalog_names[0].clone(),
                filtered_db_names[0].clone(),
            ))
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::Filters;
    use databend_common_expression::RemoteExpr;
    use databend_common_expression::Scalar;

    use super::*;
    use crate::tables_table::TablesTableWithoutHistory;

    #[test]
    fn test_scan_plan_projection_and_safe_limit() -> Result<()> {
        let schema = TablesTableWithoutHistory::schema();
        let func_ctx = FunctionContext::default();
        let name_idx = schema.index_of("name")?;

        let pd = PushDownInfo {
            projection: Some(Projection::Columns(vec![name_idx])),
            limit: Some(50),
            ..Default::default()
        };
        let plan = TablesScanPlan::parse::<false, true>(&schema, &func_ctx, &Some(pd))?;
        assert!(!plan.projection_empty);
        assert!(plan.only_get_name);
        assert!(!plan.get_stats);
        assert!(!plan.get_owner_field);
        assert_eq!(plan.safe_limit, Some(50));
        assert!(plan.needed_cols[name_idx]);
        assert_eq!(plan.needed_cols.iter().filter(|&&b| b).count(), 1);

        // When a filter is present, `safe_limit` must be disabled so post-scan filters stay exact.
        let pd_filtered = PushDownInfo {
            projection: Some(Projection::Columns(vec![])),
            limit: Some(50),
            filters: Some(Filters {
                filter: RemoteExpr::Constant {
                    span: None,
                    scalar: Scalar::Boolean(true),
                    data_type: databend_common_expression::types::DataType::Boolean,
                },
                inverted_filter: RemoteExpr::Constant {
                    span: None,
                    scalar: Scalar::Boolean(false),
                    data_type: databend_common_expression::types::DataType::Boolean,
                },
            }),
            ..Default::default()
        };
        let filtered_plan =
            TablesScanPlan::parse::<false, true>(&schema, &func_ctx, &Some(pd_filtered))?;
        assert!(filtered_plan.projection_empty);
        assert_eq!(filtered_plan.safe_limit, None);
        Ok(())
    }
}
