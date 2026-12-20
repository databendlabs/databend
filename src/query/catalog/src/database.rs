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

use std::collections::BTreeMap;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::KeyWithTenant;
use databend_common_meta_app::schema::CommitTableMetaReply;
use databend_common_meta_app::schema::CommitTableMetaReq;
use databend_common_meta_app::schema::CreateTableReply;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::DatabaseInfo;
use databend_common_meta_app::schema::DropTableByIdReq;
use databend_common_meta_app::schema::DropTableReply;
use databend_common_meta_app::schema::GetTableCopiedFileReply;
use databend_common_meta_app::schema::GetTableCopiedFileReq;
use databend_common_meta_app::schema::ListTableCopiedFileReply;
use databend_common_meta_app::schema::RenameTableReply;
use databend_common_meta_app::schema::RenameTableReq;
use databend_common_meta_app::schema::SetTableColumnMaskPolicyReply;
use databend_common_meta_app::schema::SetTableColumnMaskPolicyReq;
use databend_common_meta_app::schema::SwapTableReply;
use databend_common_meta_app::schema::SwapTableReq;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TruncateTableReply;
use databend_common_meta_app::schema::TruncateTableReq;
use databend_common_meta_app::schema::UndropTableReq;
use databend_common_meta_app::schema::UpsertTableOptionReply;
use databend_common_meta_app::schema::UpsertTableOptionReq;
use databend_common_meta_app::tenant::Tenant;
use dyn_clone::DynClone;

use crate::table::Table;

/// Which tables a listing builds and returns, decided from their metadata before building them.
#[derive(Clone, Copy, Debug)]
pub enum TableInfoFilter {
    All,
    /// Only the tables of this engine.
    Engine(&'static str),
    /// All tables except those of this engine.
    ExceptEngine(&'static str),
}

impl TableInfoFilter {
    pub fn keep(&self, info: &TableInfo) -> bool {
        match self {
            TableInfoFilter::All => true,
            TableInfoFilter::Engine(engine) => info.engine() == *engine,
            TableInfoFilter::ExceptEngine(engine) => info.engine() != *engine,
        }
    }
}

/// Databases that are built-in and cannot have tags set on them directly.
/// Includes "default" which is a special user database.
pub const BUILTIN_DATABASES: &[&str] =
    &["default", "system", "information_schema", "system_history"];

/// System databases whose objects (tables, etc.) cannot have tags set.
/// Does not include "default" since tables in default database can have tags.
pub const SYSTEM_DATABASES: &[&str] = &["system", "information_schema", "system_history"];

/// Check if a database name is a built-in database (case-insensitive).
#[inline]
pub fn is_builtin_database(name: &str) -> bool {
    BUILTIN_DATABASES
        .iter()
        .any(|db| db.eq_ignore_ascii_case(name))
}

/// Check if a database name is a system database (case-insensitive).
#[inline]
pub fn is_system_database(name: &str) -> bool {
    SYSTEM_DATABASES
        .iter()
        .any(|db| db.eq_ignore_ascii_case(name))
}

#[async_trait::async_trait]
pub trait Database: DynClone + Sync + Send {
    /// Database name.
    fn name(&self) -> &str;

    fn engine(&self) -> &str {
        self.get_db_info().engine()
    }

    fn engine_options(&self) -> &BTreeMap<String, String> {
        &self.get_db_info().meta.engine_options
    }

    fn options(&self) -> &BTreeMap<String, String> {
        &self.get_db_info().meta.options
    }

    fn get_db_info(&self) -> &DatabaseInfo;

    fn get_tenant(&self) -> &Tenant {
        self.get_db_info().name_ident.tenant()
    }

    fn get_db_name(&self) -> &str {
        self.get_db_info().name_ident.database_name()
    }

    // Initial a database.
    #[async_backtrace::framed]
    async fn init_database(&self, _tenant: &str) -> Result<()> {
        Ok(())
    }

    // Build a `Arc<dyn Table>` from `TableInfo`.
    fn get_table_by_info(&self, _table_info: &TableInfo) -> Result<Arc<dyn Table>> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement get_table_by_info in {} Database",
            self.name()
        )))
    }

    // Get one table by db and table name.
    #[async_backtrace::framed]
    async fn get_table(&self, _table_name: &str) -> Result<Arc<dyn Table>> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement get_table in {} Database",
            self.name()
        )))
    }

    /// Get multiple tables by names.
    /// Returns tables in the same order as input, skipping tables that are not found.
    #[async_backtrace::framed]
    async fn mget_tables(&self, _table_names: &[String]) -> Result<Vec<Arc<dyn Table>>> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement mget_tables in {} Database",
            self.name()
        )))
    }

    // Get one table history by db and table name.
    #[async_backtrace::framed]
    async fn get_table_history(&self, _table_name: &str) -> Result<Vec<Arc<dyn Table>>> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement get_table_history in {} Database",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn list_tables(&self) -> Result<Vec<Arc<dyn Table>>> {
        Ok(vec![])
    }

    /// Lists the names and ids of the tables whose name starts with `name_prefix` without
    /// reading their metadata, or `None` if this database cannot. Then list its tables through
    /// `Catalog::list_tables`, as some catalogs list the tables of their databases themselves.
    #[async_backtrace::framed]
    async fn list_table_ids(&self, _name_prefix: &str) -> Result<Option<Vec<(String, u64)>>> {
        Ok(None)
    }

    /// Builds the `tables` given by name and id, such as those of `list_table_ids`, that still
    /// exist and whose metadata passes `keep`, leaving out the others before building them.
    /// Like `list_tables`, a table whose metadata cannot be decoded is left out too. A database
    /// whose `list_table_ids` returns `Some` implements this.
    #[async_backtrace::framed]
    async fn list_tables_by_ids(
        &self,
        _tables: Vec<(String, u64)>,
        _keep: TableInfoFilter,
    ) -> Result<Vec<Arc<dyn Table>>> {
        Err(ErrorCode::Unimplemented(format!(
            "Database {} cannot list tables by id",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn trigger_use(&self) -> Result<()> {
        Ok(())
    }

    #[async_backtrace::framed]
    async fn refresh_table(&self, _table_name: &str) -> Result<()> {
        Ok(())
    }

    #[async_backtrace::framed]
    async fn refresh_database(&self) -> Result<()> {
        Ok(())
    }

    #[async_backtrace::framed]
    async fn list_tables_names(&self) -> Result<Vec<String>> {
        Ok(vec![])
    }

    #[async_backtrace::framed]
    async fn list_tables_history(
        &self,
        _include_non_retainable: bool,
    ) -> Result<Vec<Arc<dyn Table>>> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement list_tables_history in {} Database",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn create_table(&self, _req: CreateTableReq) -> Result<CreateTableReply> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement create_table in {} Database",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn drop_table_by_id(&self, _req: DropTableByIdReq) -> Result<DropTableReply> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement drop_table_by_id in {} Database",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn undrop_table(&self, _req: UndropTableReq) -> Result<()> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement undrop_table in {} Database",
            self.name()
        )))
    }

    async fn commit_table_meta(&self, _req: CommitTableMetaReq) -> Result<CommitTableMetaReply> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement commit_table_meta in {} Database",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn rename_table(&self, _req: RenameTableReq) -> Result<RenameTableReply> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement rename_table in {} Database",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn swap_table(&self, _req: SwapTableReq) -> Result<SwapTableReply> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement swap_table in {} Database",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn update_options(
        &self,
        _expected_meta_seq: u64,
        _options: BTreeMap<String, String>,
    ) -> Result<()> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement update_options in {} Database",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn upsert_table_option(
        &self,
        _req: UpsertTableOptionReq,
    ) -> Result<UpsertTableOptionReply> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement upsert_table_option in {} Database",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn set_table_column_mask_policy(
        &self,
        _req: SetTableColumnMaskPolicyReq,
    ) -> Result<SetTableColumnMaskPolicyReply> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement set_table_column_mask_policy in {} Database",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn get_table_copied_file_info(
        &self,
        _req: GetTableCopiedFileReq,
    ) -> Result<GetTableCopiedFileReply> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement get_table_copied_file_info in {} Database",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn list_table_copied_file_info(
        &self,
        _table_id: u64,
    ) -> Result<ListTableCopiedFileReply> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement list_table_copied_file_info in {} Database",
            self.name()
        )))
    }

    #[async_backtrace::framed]
    async fn truncate_table(&self, _req: TruncateTableReq) -> Result<TruncateTableReply> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement truncate_table in {} Database",
            self.name()
        )))
    }
}
