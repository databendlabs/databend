// Copyright 2023 Databend Cloud
//
// Licensed under the Elastic License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::AbortChecker;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_meta_app::schema::TableInfo;
use databend_enterprise_features::vacuum::VacuumDropTablesResult;
use databend_enterprise_features::vacuum::VacuumHandler;
use databend_enterprise_features::vacuum::VacuumTempOptions;
use databend_enterprise_features::vacuum::set_vacuum_handler;

use crate::storages::fuse::operations::vacuum_table_v2::do_vacuum2;
use crate::storages::fuse::operations::vacuum_temporary_files::do_vacuum_temporary_files;
use crate::storages::fuse::vacuum_drop_tables;
pub struct RealVacuumHandler {}

#[async_trait::async_trait]
impl VacuumHandler for RealVacuumHandler {
    async fn vacuum_secondary_index(
        &self,
        table: &dyn Table,
        ctx: Arc<dyn TableContext>,
        version: &str,
    ) -> Result<()> {
        let table = databend_common_storages_fuse::FuseTable::try_from_table(table)?;
        super::vacuum_derived_objects::vacuum_secondary_index(table, &ctx, version).await
    }

    async fn do_vacuum2(
        &self,
        table: &dyn Table,
        ctx: Arc<dyn TableContext>,
        respect_flash_back: bool,
    ) -> Result<()> {
        do_vacuum2(table, ctx, respect_flash_back).await
    }

    async fn do_vacuum_drop_tables(
        &self,
        ctx: Arc<dyn TableContext>,
        threads_nums: usize,
        tables: Vec<TableInfo>,
        safe_clone_table_ids: HashSet<u64>,
    ) -> VacuumDropTablesResult {
        vacuum_drop_tables(ctx, threads_nums, tables, safe_clone_table_ids).await
    }

    async fn do_vacuum_temporary_files(
        &self,
        abort_checker: AbortChecker,
        temporary_dir: String,
        options: &VacuumTempOptions,
        vacuum_limit: usize,
    ) -> Result<usize> {
        do_vacuum_temporary_files(abort_checker, temporary_dir, options, vacuum_limit).await
    }
}

impl RealVacuumHandler {
    pub fn init() -> Result<()> {
        set_vacuum_handler(Arc::new(RealVacuumHandler {}));
        Ok(())
    }
}
