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

use std::any::Any;
use std::sync::Arc;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::DistributionLevel;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_meta_app::schema::CatalogNameIdent;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::tenant::Tenant;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::EmptySource;

use super::source::DatabasesScanPlan;
use super::source::DatabasesTableSource;
use crate::table::SystemTablePart;
use crate::util::extract_leveled_strings;
use crate::util::generate_default_catalog_meta;

pub type DatabasesTableWithHistory = DatabasesTable<true>;
pub type DatabasesTableWithoutHistory = DatabasesTable<false>;

pub struct DatabasesTable<const WITH_HISTORY: bool> {
    table_info: TableInfo,
}

impl<const WITH_HISTORY: bool> DatabasesTable<WITH_HISTORY> {
    pub(super) const TABLE_NAME: &'static str = if WITH_HISTORY {
        "databases_with_history"
    } else {
        "databases"
    };

    pub fn schema() -> TableSchemaRef {
        TableSchemaRefExt::create(vec![
            TableField::new("catalog", TableDataType::String),
            TableField::new("name", TableDataType::String),
            TableField::new("database_id", TableDataType::Number(NumberDataType::UInt64)),
            TableField::new(
                "owner",
                TableDataType::Nullable(Box::from(TableDataType::String)),
            ),
            TableField::new(
                "dropped_on",
                TableDataType::Nullable(Box::new(TableDataType::Timestamp)),
            ),
        ])
    }

    pub fn create(table_id: u64, ctl_name: &str) -> Arc<dyn Table> {
        let name = Self::TABLE_NAME;
        let table_info = TableInfo {
            desc: format!("'system'.'{name}'"),
            name: name.to_owned(),
            ident: TableIdent::new(table_id, 0),
            meta: TableMeta {
                schema: Self::schema(),
                engine: "SystemDatabases".to_string(),
                ..Default::default()
            },
            catalog_info: Arc::new(CatalogInfo {
                name_ident: CatalogNameIdent::new(Tenant::new_literal("dummy"), ctl_name).into(),
                meta: generate_default_catalog_meta(),
                ..Default::default()
            }),
            ..Default::default()
        };

        Arc::new(Self { table_info })
    }

    fn parse_scan_plan(
        schema: &TableSchemaRef,
        func_ctx: &FunctionContext,
        push_downs: &Option<PushDownInfo>,
    ) -> Result<DatabasesScanPlan> {
        let num_fields = schema.fields().len();
        let mut needed_cols = vec![true; num_fields];
        let mut projection_empty = false;
        let mut filter_catalog_name = None;
        let mut safe_limit = None;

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
                let (catalog_name, _) = extract_leveled_strings(&expr, &["catalog"], func_ctx)?;
                filter_catalog_name = Some(catalog_name);
            }
        }

        let get_owner_field = schema
            .index_of("owner")
            .ok()
            .is_some_and(|idx| needed_cols[idx]);

        Ok(DatabasesScanPlan {
            needed_cols,
            projection_empty,
            get_owner_field,
            safe_limit,
            filter_catalog_name,
        })
    }
}

#[async_trait::async_trait]
impl<const WITH_HISTORY: bool> Table for DatabasesTable<WITH_HISTORY> {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn distribution_level(&self) -> DistributionLevel {
        DistributionLevel::Cluster
    }

    fn get_table_info(&self) -> &TableInfo {
        &self.table_info
    }

    #[async_backtrace::framed]
    async fn read_partitions(
        &self,
        _ctx: Arc<dyn TableContext>,
        _push_downs: Option<PushDownInfo>,
        _dry_run: bool,
    ) -> Result<(PartStatistics, Partitions)> {
        Ok((
            PartStatistics::default(),
            Partitions::create(PartitionsShuffleKind::Seq, vec![Arc::new(Box::new(
                SystemTablePart,
            ))]),
        ))
    }

    fn read_data(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        _cache_policy: CachePolicy,
    ) -> Result<()> {
        if plan.parts.partitions.is_empty() {
            pipeline.add_source(EmptySource::create, 1)?;
            return Ok(());
        }

        let func_ctx = ctx.get_function_context()?;
        let schema = self.table_info.meta.schema.clone();
        let scan_plan = Self::parse_scan_plan(&schema, &func_ctx, &plan.push_downs)?;
        let catalog_name = self.table_info.catalog().to_string();
        let scan_progress = ctx.get_scan_progress();

        pipeline.add_source(
            |output| {
                DatabasesTableSource::<WITH_HISTORY>::create(
                    ctx.clone(),
                    catalog_name.clone(),
                    schema.clone(),
                    scan_plan.clone(),
                    output,
                    scan_progress.clone(),
                )
            },
            1,
        )
    }
}
