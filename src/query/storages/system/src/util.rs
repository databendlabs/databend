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

use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchema;
use databend_common_expression::expr::*;
use databend_common_expression::filter_helper::FilterHelpers;
use databend_common_expression::type_check::check_string;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::StringType;
use databend_common_expression::utils::FromData;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_meta_app::schema::CatalogMeta;
use databend_common_meta_app::schema::CatalogOption;
use futures::FutureExt;

/// Whether the session holds the global GRANT privilege, which lets it see every user and
/// role of the tenant (`system.users`, `system.roles`, `SHOW GRANTS OF ROLE`).
pub async fn has_global_grant(ctx: &dyn TableContext) -> Result<bool> {
    match ctx
        .validate_privilege(&GrantObject::Global, UserPrivilegeType::Grant, false)
        .await
    {
        Ok(()) => Ok(true),
        Err(err) if err.code() == ErrorCode::PERMISSION_DENIED => Ok(false),
        Err(err) => Err(err),
    }
}

pub fn generate_default_catalog_meta() -> CatalogMeta {
    CatalogMeta {
        catalog_option: CatalogOption::Default,
        created_on: Default::default(),
    }
}

pub fn extract_leveled_strings(
    expr: &Expr<String>,
    level_names: &[&str],
    func_ctx: &FunctionContext,
) -> Result<(Vec<String>, Vec<String>)> {
    let mut res1 = vec![];
    let mut res2 = vec![];
    let leveld_results =
        FilterHelpers::find_leveled_eq_filters(expr, level_names, func_ctx, &BUILTIN_FUNCTIONS)?;

    for (i, scalars) in leveld_results.into_iter().enumerate() {
        for r in scalars {
            let data_type = r.as_ref().infer_data_type();
            let e = Expr::Constant(Constant {
                span: None,
                scalar: r,
                data_type,
            });

            if let Ok(s) = check_string::<usize>(None, func_ctx, e, &BUILTIN_FUNCTIONS) {
                match i {
                    0 => res1.push(s),
                    1 => res2.push(s),
                    _ => unreachable!(),
                }
            }
        }
    }
    Ok((res1, res2))
}

/// The top-level conjuncts of `filter`: a row passes `filter` only if it passes each of them.
fn conjuncts<'a>(filter: &'a Expr<String>, out: &mut Vec<&'a Expr<String>>) {
    match filter {
        Expr::FunctionCall(FunctionCall { function, args, .. })
            if matches!(function.signature.name.as_str(), "and" | "and_filters") =>
        {
            for arg in args {
                conjuncts(arg, out);
            }
        }
        _ => out.push(filter),
    }
}

/// Only deterministic top-level conjuncts on available columns can safely discard rows.
/// The scan still applies the full filter. `None` keeps every row.
/// Evaluate on the query runtime, not the system table's IO worker.
pub async fn prefilter_rows<F>(
    filter: &Expr<String>,
    block: DataBlock,
    column_index: F,
    func_ctx: &FunctionContext,
) -> Option<MutableBitmap>
where
    F: Fn(&str) -> Option<usize>,
{
    let mut parts = Vec::new();
    conjuncts(filter, &mut parts);
    let column_index = &column_index;
    let exprs: Vec<Expr> = parts
        .into_iter()
        .filter(|part| part.is_deterministic(&BUILTIN_FUNCTIONS))
        .filter_map(|part| {
            part.clone()
                .project_column_ref(|name| {
                    column_index(name).ok_or_else(|| ErrorCode::Internal("column not in the block"))
                })
                .ok()
        })
        .collect();
    if exprs.is_empty() {
        return None;
    }
    let func_ctx = func_ctx.clone();
    let evaluate = async move {
        let rows = block.num_rows();
        let evaluator = Evaluator::new(&block, &func_ctx, &BUILTIN_FUNCTIONS);
        let mut selection: Option<MutableBitmap> = None;
        for expr in &exprs {
            // A conjunct that fails to evaluate here is left to the scan.
            let Ok(value) = evaluator.run(expr) else {
                continue;
            };
            let accepted =
                FilterHelpers::filter_to_bitmap(FilterHelpers::decode_predicate(value), rows);
            selection = Some(match selection {
                None => accepted,
                Some(selected) => selected & &accepted.freeze(),
            });
        }
        Ok(selection)
    };
    // Boxed so callers in `#[async_trait]` processors don't hit rust-lang/rust#100013 on `F`.
    GlobalQueryRuntime::run("system::prefilter_rows", evaluate)
        .boxed()
        .await
        .ok()
        .flatten()
}

/// Filter on `database` and `table_column` (`name` or `table`) before reading table metadata.
#[derive(Clone, Copy)]
pub(crate) struct NameFilter<'a> {
    pub filter: &'a Expr<String>,
    pub func_ctx: &'a FunctionContext,
    pub table_column: &'static str,
}

impl<'a> NameFilter<'a> {
    pub(crate) fn for_name(filter: &'a Expr<String>, func_ctx: &'a FunctionContext) -> Self {
        Self {
            filter,
            func_ctx,
            table_column: "name",
        }
    }

    pub(crate) fn for_table(filter: &'a Expr<String>, func_ctx: &'a FunctionContext) -> Self {
        Self {
            filter,
            func_ctx,
            table_column: "table",
        }
    }

    pub(crate) async fn select(
        &self,
        db_name: &str,
        tables: Vec<(String, u64)>,
    ) -> Vec<(String, u64)> {
        if tables.is_empty() {
            return tables;
        }
        let mut parts = Vec::new();
        conjuncts(self.filter, &mut parts);
        let table_column = self.table_column;
        let exprs: Vec<Expr> = parts
            .into_iter()
            .filter(|part| part.is_deterministic(&BUILTIN_FUNCTIONS))
            .filter_map(|part| {
                part.clone()
                    .project_column_ref(|name| match name.as_str() {
                        "database" => Ok(0),
                        col if col == table_column => Ok(1),
                        _ => Err(ErrorCode::Internal("column not in the block")),
                    })
                    .ok()
            })
            .collect();
        if exprs.is_empty() {
            return tables;
        }
        let db_name = db_name.to_string();
        let func_ctx = self.func_ctx.clone();
        GlobalQueryRuntime::run("system::NameFilter::select", async move {
            let rows = tables.len();
            let names: Vec<&str> = tables.iter().map(|(name, _)| name.as_str()).collect();
            let block = DataBlock::new(
                vec![
                    BlockEntry::new_const_column_arg::<StringType>(db_name, rows),
                    StringType::from_data(names).into(),
                ],
                rows,
            );
            let evaluator = Evaluator::new(&block, &func_ctx, &BUILTIN_FUNCTIONS);
            let mut selection: Option<MutableBitmap> = None;
            for expr in &exprs {
                let Ok(value) = evaluator.run(expr) else {
                    continue;
                };
                let accepted =
                    FilterHelpers::filter_to_bitmap(FilterHelpers::decode_predicate(value), rows);
                selection = Some(match selection {
                    None => accepted,
                    Some(selected) => selected & &accepted.freeze(),
                });
            }
            Ok::<_, ErrorCode>(match selection {
                Some(sel) => tables
                    .into_iter()
                    .enumerate()
                    .filter(|(row, _)| sel.get(*row))
                    .map(|(_, table)| table)
                    .collect(),
                None => tables,
            })
        })
        .boxed()
        .await
        .unwrap_or_default()
    }

    pub(crate) async fn select_names(&self, db_name: &str, names: Vec<String>) -> Vec<String> {
        if names.is_empty() {
            return names;
        }
        let mut parts = Vec::new();
        conjuncts(self.filter, &mut parts);
        let table_column = self.table_column;
        let exprs: Vec<Expr> = parts
            .into_iter()
            .filter(|part| part.is_deterministic(&BUILTIN_FUNCTIONS))
            .filter_map(|part| {
                part.clone()
                    .project_column_ref(|name| match name.as_str() {
                        "database" => Ok(0),
                        col if col == table_column => Ok(1),
                        _ => Err(ErrorCode::Internal("column not in the block")),
                    })
                    .ok()
            })
            .collect();
        if exprs.is_empty() {
            return names;
        }
        let db_name = db_name.to_string();
        let func_ctx = self.func_ctx.clone();
        GlobalQueryRuntime::run("system::NameFilter::select_names", async move {
            let rows = names.len();
            let refs: Vec<&str> = names.iter().map(String::as_str).collect();
            let block = DataBlock::new(
                vec![
                    BlockEntry::new_const_column_arg::<StringType>(db_name, rows),
                    StringType::from_data(refs).into(),
                ],
                rows,
            );
            let evaluator = Evaluator::new(&block, &func_ctx, &BUILTIN_FUNCTIONS);
            let mut selection: Option<MutableBitmap> = None;
            for expr in &exprs {
                let Ok(value) = evaluator.run(expr) else {
                    continue;
                };
                let accepted =
                    FilterHelpers::filter_to_bitmap(FilterHelpers::decode_predicate(value), rows);
                selection = Some(match selection {
                    None => accepted,
                    Some(selected) => selected & &accepted.freeze(),
                });
            }
            Ok::<_, ErrorCode>(match selection {
                Some(sel) => names
                    .into_iter()
                    .enumerate()
                    .filter(|(row, _)| sel.get(*row))
                    .map(|(_, name)| name)
                    .collect(),
                None => names,
            })
        })
        .boxed()
        .await
        .unwrap_or_default()
    }
}

/// Whether the scan reads `column` of `schema`.
pub fn is_projected(push_downs: &Option<PushDownInfo>, schema: &TableSchema, column: &str) -> bool {
    match push_downs.as_ref().and_then(|p| p.projection.as_ref()) {
        Some(Projection::Columns(indexes)) => schema
            .index_of(column)
            .is_ok_and(|index| indexes.contains(&index)),
        _ => true,
    }
}

/// Disable table info refresh for catalog (for performance).
pub fn disable_catalog_refresh(catalog: Arc<dyn Catalog>) -> Result<Arc<dyn Catalog>> {
    catalog.disable_table_info_refresh()
}
