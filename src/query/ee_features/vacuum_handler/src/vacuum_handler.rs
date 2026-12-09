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
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use databend_common_base::base::GlobalInstance;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::AbortChecker;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::storage::StorageParams;
// ids of the tables whose data failed to be removed
pub type VacuumDropTablesResult = Result<HashSet<u64>>;

#[async_trait::async_trait]
pub trait VacuumHandler: Sync + Send {
    async fn do_vacuum2(
        &self,
        table: &dyn Table,
        ctx: Arc<dyn TableContext>,
        respect_flash_back: bool,
    ) -> Result<()>;

    /// `fallback_storage_params` maps a table id to storage params to retry with when removing
    /// the table's directory is denied access with its own storage params.
    async fn do_vacuum_drop_tables(
        &self,
        threads_nums: usize,
        tables: Vec<TableInfo>,
        safe_clone_table_ids: HashSet<u64>,
        fallback_storage_params: HashMap<u64, StorageParams>,
    ) -> VacuumDropTablesResult;

    /// Returns the share of `vacuum_limit` used: files known to be removed plus those of failed
    /// delete requests that may have been removed before the error. Files known to be removed
    /// are reported through [`VacuumReport`].
    async fn do_vacuum_temporary_files(
        &self,
        abort_checker: AbortChecker,
        temporary_dir: String,
        options: &VacuumTempOptions,
        vacuum_limit: usize,
    ) -> Result<usize>;
}

/// Called after each delete batch with the total number of files removed so far.
pub type VacuumReport = Arc<dyn Fn(usize) + Send + Sync>;

#[derive(Clone)]
pub enum VacuumTempOptions {
    // nodes, query_id
    QueryHook(Vec<usize>, String),
    // retain duration, progress report
    VacuumCommand(Option<Duration>, VacuumReport),
}

pub struct VacuumHandlerWrapper {
    handler: Box<dyn VacuumHandler>,
}

impl VacuumHandlerWrapper {
    pub fn new(handler: Box<dyn VacuumHandler>) -> Self {
        Self { handler }
    }

    #[async_backtrace::framed]
    pub async fn do_vacuum2(
        &self,
        table: &dyn Table,
        ctx: Arc<dyn TableContext>,
        respect_flash_back: bool,
    ) -> Result<()> {
        self.handler
            .do_vacuum2(table, ctx, respect_flash_back)
            .await
    }

    #[async_backtrace::framed]
    pub async fn do_vacuum_drop_tables(
        &self,
        threads_nums: usize,
        tables: Vec<TableInfo>,
        safe_clone_table_ids: HashSet<u64>,
        fallback_storage_params: HashMap<u64, StorageParams>,
    ) -> VacuumDropTablesResult {
        self.handler
            .do_vacuum_drop_tables(
                threads_nums,
                tables,
                safe_clone_table_ids,
                fallback_storage_params,
            )
            .await
    }

    #[async_backtrace::framed]
    pub async fn do_vacuum_temporary_files(
        &self,
        abort_checker: AbortChecker,
        temporary_dir: String,
        options: &VacuumTempOptions,
        vacuum_limit: usize,
    ) -> Result<usize> {
        self.handler
            .do_vacuum_temporary_files(abort_checker, temporary_dir, options, vacuum_limit)
            .await
    }
}

pub fn get_vacuum_handler() -> Arc<VacuumHandlerWrapper> {
    GlobalInstance::get()
}
