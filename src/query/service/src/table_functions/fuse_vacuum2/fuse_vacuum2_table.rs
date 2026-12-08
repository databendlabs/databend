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

use databend_common_catalog::catalog_kind::CATALOG_DEFAULT;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::table_args::TableArgs;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_license::license::Feature::Vacuum;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_storages_fuse::table_functions::SimpleTableFunc;
use databend_common_storages_fuse::table_functions::bool_literal;
use databend_common_storages_fuse::table_functions::bool_value;
use databend_common_storages_fuse::table_functions::get_vacuum_target;
use databend_common_storages_fuse::table_functions::parse_db_tb_args;
use databend_common_storages_fuse::table_functions::string_literal;
use databend_common_storages_fuse::table_functions::string_value;

use crate::sessions::TableContext;
use crate::table_functions::fuse_vacuum2::vacuum_resolved_table;
use crate::table_functions::fuse_vacuum2::vacuum_tables;

enum Vacuum2TableArgs {
    SingleTable {
        arg_database_name: String,
        arg_table_name: String,
        respect_flash_back: Option<bool>,
    },
    All,
}

impl From<&Vacuum2TableArgs> for TableArgs {
    fn from(value: &Vacuum2TableArgs) -> Self {
        match value {
            Vacuum2TableArgs::SingleTable {
                arg_database_name,
                arg_table_name,
                respect_flash_back,
            } => TableArgs::new_positioned(vec![
                string_literal(arg_database_name.as_str()),
                string_literal(arg_table_name.as_str()),
                bool_literal(respect_flash_back.unwrap_or_default()),
            ]),
            Vacuum2TableArgs::All => TableArgs::new_positioned(vec![]),
        }
    }
}

pub struct FuseVacuum2Table {
    args: Vacuum2TableArgs,
}

#[async_trait::async_trait]
impl SimpleTableFunc for FuseVacuum2Table {
    fn table_args(&self) -> Option<TableArgs> {
        Some((&self.args).into())
    }

    fn schema(&self) -> TableSchemaRef {
        TableSchemaRefExt::create(vec![TableField::new("vacuumed", TableDataType::String)])
    }

    async fn apply(
        &self,
        ctx: &Arc<dyn TableContext>,
        _: &DataSourcePlan,
    ) -> Result<Option<DataBlock>> {
        let (target, respect_flash_back) = match &self.args {
            Vacuum2TableArgs::SingleTable {
                arg_database_name,
                arg_table_name,
                respect_flash_back,
            } => (
                Some((arg_database_name.as_str(), arg_table_name.as_str())),
                respect_flash_back.unwrap_or_default(),
            ),
            Vacuum2TableArgs::All => (None, false),
        };
        let table = get_vacuum_target(ctx.as_ref(), target).await?;
        LicenseManagerSwitch::instance().check_enterprise_enabled(ctx.get_license_key(), Vacuum)?;

        match table {
            Some(table) => vacuum_resolved_table(ctx, table.as_ref(), respect_flash_back).await?,
            None => {
                let catalog = ctx.get_catalog(CATALOG_DEFAULT).await?;
                vacuum_tables(ctx, catalog.as_ref(), None).await?
            }
        };
        Ok(None)
    }

    fn create(func_name: &str, table_args: TableArgs) -> Result<Self>
    where Self: Sized {
        let args = match table_args.positioned.len() {
            0 => Vacuum2TableArgs::All,
            2 => {
                let (arg_database_name, arg_table_name) = parse_db_tb_args(&table_args, func_name)?;
                Vacuum2TableArgs::SingleTable {
                    arg_database_name,
                    arg_table_name,
                    respect_flash_back: None,
                }
            }
            3 => {
                let args = table_args.expect_all_positioned(func_name, None)?;

                let arg_database_name = string_value(&args[0])?;
                let arg_table_name = string_value(&args[1])?;
                let arg_respect_flash_back = bool_value(&args[2])?;
                Vacuum2TableArgs::SingleTable {
                    arg_database_name,
                    arg_table_name,
                    respect_flash_back: Some(arg_respect_flash_back),
                }
            }
            _ => {
                return Err(ErrorCode::NumberArgumentsNotMatch(
                    "Expected 0 or 2 arguments".to_string(),
                ));
            }
        };
        Ok(Self { args })
    }
}
