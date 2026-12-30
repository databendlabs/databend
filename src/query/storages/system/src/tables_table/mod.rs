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

mod block_builder;
mod plan;
mod source;

use std::any::Any;
use std::sync::Arc;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::database::TableInfoFilter;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::DistributionLevel;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_meta_app::schema::CatalogNameIdent;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::tenant::Tenant;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::EmptySource;
use databend_common_storages_basic::view_table::VIEW_ENGINE;
use databend_common_storages_stream::stream_table::STREAM_ENGINE;

use self::plan::TablesScanPlan;
use self::source::TablesScanShared;
use self::source::TablesTableSource;
use crate::table::SystemTablePart;
use crate::util::generate_default_catalog_meta;

pub struct TablesTable<const WITH_HISTORY: bool, const WITHOUT_VIEW: bool> {
    table_info: TableInfo,
}

pub type TablesTableWithHistory = TablesTable<true, true>;
pub type TablesTableWithoutHistory = TablesTable<false, true>;
pub type ViewsTableWithHistory = TablesTable<true, false>;
pub type ViewsTableWithoutHistory = TablesTable<false, false>;

pub trait TablesTableSpec: Send + Sync + 'static {
    const TABLE_NAME: &'static str;
    const FILTER: TableInfoFilter;
}

macro_rules! impl_tables_table_spec {
    ($with_history:expr, $without_view:expr, $table_name:expr) => {
        impl TablesTableSpec for TablesTable<$with_history, $without_view> {
            const TABLE_NAME: &'static str = $table_name;
            // system.tables includes views but not streams, so information_schema.tables reads it
            // without a union with system.views. system.views includes only views.
            const FILTER: TableInfoFilter = if $without_view {
                TableInfoFilter::ExceptEngine(STREAM_ENGINE)
            } else {
                TableInfoFilter::Engine(VIEW_ENGINE)
            };
        }
    };
}

impl_tables_table_spec!(true, true, "tables_with_history");
impl_tables_table_spec!(false, true, "tables");
impl_tables_table_spec!(true, false, "views_with_history");
impl_tables_table_spec!(false, false, "views");

impl<const WITH_HISTORY: bool, const WITHOUT_VIEW: bool> TablesTable<WITH_HISTORY, WITHOUT_VIEW>
where Self: TablesTableSpec
{
    pub fn schema() -> TableSchemaRef {
        if WITHOUT_VIEW {
            TableSchemaRefExt::create(vec![
                TableField::new("catalog", TableDataType::String),
                TableField::new("database", TableDataType::String),
                TableField::new("database_id", TableDataType::Number(NumberDataType::UInt64)),
                TableField::new("name", TableDataType::String),
                TableField::new("table_id", TableDataType::Number(NumberDataType::UInt64)),
                TableField::new(
                    "total_columns",
                    TableDataType::Number(NumberDataType::UInt64),
                ),
                TableField::new("engine", TableDataType::String),
                TableField::new("engine_full", TableDataType::String),
                TableField::new("cluster_by", TableDataType::String),
                TableField::new("is_transient", TableDataType::String),
                TableField::new("is_attach", TableDataType::String),
                TableField::new("created_on", TableDataType::Timestamp),
                TableField::new(
                    "dropped_on",
                    TableDataType::Nullable(Box::new(TableDataType::Timestamp)),
                ),
                TableField::new("updated_on", TableDataType::Timestamp),
                TableField::new(
                    "num_rows",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "data_size",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "data_compressed_size",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "index_size",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "bloom_index_size",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "ngram_index_size",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "inverted_index_size",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "vector_index_size",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "virtual_column_size",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "number_of_segments",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "number_of_blocks",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "owner",
                    TableDataType::Nullable(Box::new(TableDataType::String)),
                ),
                TableField::new("comment", TableDataType::String),
                TableField::new("table_type", TableDataType::String),
                TableField::new("is_external", TableDataType::Boolean),
                TableField::new("table_option", TableDataType::String),
                TableField::new("storage_param", TableDataType::String),
            ])
        } else {
            TableSchemaRefExt::create(vec![
                TableField::new("catalog", TableDataType::String),
                TableField::new("database", TableDataType::String),
                TableField::new("database_id", TableDataType::Number(NumberDataType::UInt64)),
                TableField::new("name", TableDataType::String),
                TableField::new("table_id", TableDataType::Number(NumberDataType::UInt64)),
                TableField::new("engine", TableDataType::String),
                TableField::new("engine_full", TableDataType::String),
                TableField::new("created_on", TableDataType::Timestamp),
                TableField::new(
                    "dropped_on",
                    TableDataType::Nullable(Box::new(TableDataType::Timestamp)),
                ),
                TableField::new("updated_on", TableDataType::Timestamp),
                TableField::new(
                    "owner",
                    TableDataType::Nullable(Box::new(TableDataType::String)),
                ),
                TableField::new("comment", TableDataType::String),
                TableField::new("view_query", TableDataType::String),
            ])
        }
    }

    pub fn create(table_id: u64, ctl_name: &str) -> Arc<dyn Table> {
        let name = Self::TABLE_NAME;
        let table_info = TableInfo {
            desc: format!("'system'.'{name}'"),
            name: name.to_owned(),
            ident: TableIdent::new(table_id, 0),
            meta: TableMeta {
                schema: Self::schema(),
                engine: "SystemTables".to_string(),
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
}

#[async_trait::async_trait]
impl<const WITH_HISTORY: bool, const WITHOUT_VIEW: bool> Table
    for TablesTable<WITH_HISTORY, WITHOUT_VIEW>
where Self: TablesTableSpec
{
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn distribution_level(&self) -> DistributionLevel {
        // Non-local distribution ensures system.tables can JOIN or UNION with any other table.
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
        let scan_plan = TablesScanPlan::parse::<WITH_HISTORY, WITHOUT_VIEW>(
            &schema,
            &func_ctx,
            &plan.push_downs,
        )?;

        let shared = TablesScanShared::<WITH_HISTORY, WITHOUT_VIEW>::new(
            ctx.clone(),
            self.table_info.catalog().to_string(),
            schema,
            func_ctx,
            scan_plan,
        );
        let num_workers = shared.recommended_workers()?;
        let scan_progress = ctx.get_scan_progress();

        pipeline.add_source(
            |output| TablesTableSource::create(shared.clone(), output, scan_progress.clone()),
            num_workers,
        )
    }
}
