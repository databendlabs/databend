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

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use databend_common_base::base::GlobalInstance;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::AbortChecker;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_meta_app::schema::TableInfo;

/// IDs of tables whose data failed to be removed.
pub type VacuumDropTablesResult = Result<HashSet<u64>>;

/// Only explicit maintenance has already been authorized to use session retention.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VacuumMode {
    Automatic,
    Explicit { respect_flash_back: bool },
}

#[async_trait::async_trait]
pub trait VacuumHandler: Sync + Send + 'static {
    async fn do_vacuum2(
        &self,
        table: &dyn Table,
        ctx: Arc<dyn TableContext>,
        mode: VacuumMode,
    ) -> Result<()>;

    async fn do_vacuum_drop_tables(
        &self,
        ctx: Arc<dyn TableContext>,
        threads_nums: usize,
        tables: Vec<TableInfo>,
        safe_clone_table_ids: HashSet<u64>,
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

pub fn set_vacuum_handler(handler: Arc<dyn VacuumHandler>) {
    GlobalInstance::set(handler);
}

pub fn get_vacuum_handler() -> Arc<dyn VacuumHandler> {
    GlobalInstance::get()
}
