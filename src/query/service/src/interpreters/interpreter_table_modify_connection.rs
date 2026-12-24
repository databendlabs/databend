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

use databend_common_ast::ast::UriLocation;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::DatabaseType;
use databend_common_sql::binder::StageResolver;
use databend_common_sql::plans::ModifyTableConnectionPlan;
use databend_common_storage::EndpointPolicyScope;
use databend_common_storage::check_operator;
use databend_common_storage::init_operator_with_policy_scope;
use databend_common_storages_basic::view_table::VIEW_ENGINE;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_stream::stream_table::STREAM_ENGINE;
use databend_common_users::UserApiProvider;
use log::debug;

use crate::interpreters::Interpreter;
use crate::interpreters::interpreter_table_add_column::commit_table_meta;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;

pub struct ModifyTableConnectionInterpreter {
    ctx: Arc<QueryContext>,
    plan: ModifyTableConnectionPlan,
}

impl ModifyTableConnectionInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: ModifyTableConnectionPlan) -> Result<Self> {
        Ok(ModifyTableConnectionInterpreter { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for ModifyTableConnectionInterpreter {
    fn name(&self) -> &str {
        "ModifyTableConnectionInterpreter"
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            let catalog_name = self.plan.catalog.as_str();
            let db_name = self.plan.database.as_str();
            let tbl_name = self.plan.table.as_str();

            let table = self
                .ctx
                .get_catalog(catalog_name)
                .await?
                .get_table(&self.ctx.get_tenant(), db_name, tbl_name)
                .await?;

            // check mutability
            table.check_mutable()?;

            let table_info = table.get_table_info();
            let engine = table.engine();
            if matches!(engine, VIEW_ENGINE | STREAM_ENGINE) {
                return Err(ErrorCode::TableEngineNotSupported(format!(
                    "{}.{} engine is {} that doesn't support alter",
                    self.plan.database, self.plan.table, engine
                )));
            }
            if table_info.db_type != DatabaseType::NormalDB {
                return Err(ErrorCode::TableEngineNotSupported(format!(
                    "{}.{} doesn't support alter",
                    self.plan.database, self.plan.table
                )));
            }
            let Some(old_sp) = table_info.meta.storage_params.clone() else {
                return Err(ErrorCode::TableEngineNotSupported(format!(
                    "{}.{} is not an external table, cannot alter connection",
                    self.plan.database, self.plan.table
                )));
            };

            debug!("old storage params before update: {old_sp:?}");

            // This location is used to parse the storage parameters from the URI.
            //
            // We don't really this this location to replace the old one, we just parse it out and change the storage parameters on needs.
            let mut location = UriLocation::new(
                // The storage type is not changeable, we just use the old one.
                old_sp.storage_type().to_string(),
                // name is not changeable, we just use a dummy value here.
                "test".to_string(),
                // root is not changeable, we just use a dummy value here.
                "/".to_string(),
                self.plan.new_connection.clone(),
            );
            // NOTE: never use this storage params directly.
            let stage_resolver = StageResolver::from_table_context(
                self.ctx.clone(),
                UserApiProvider::instance(),
                GlobalConfig::instance().storage.allow_insecure,
            )?;
            stage_resolver.ensure_inline_location_allowed().await?;
            let updated_sp = stage_resolver
                .resolve_storage_params_from_uri(&mut location, "when ALTER TABLE CONNECTION")
                .await?;

            debug!("storage params used for update: {updated_sp:?}");
            let new_sp = old_sp.apply_update(updated_sp)?;
            debug!("new storage params been updated: {new_sp:?}");

            // Check the storage params via init operator.
            let op = init_operator_with_policy_scope(&new_sp, EndpointPolicyScope::External)
                .map_err(|err| {
                    ErrorCode::InvalidConfig(format!(
                        "Input storage config for stage is invalid: {err:?}"
                    ))
                })?;
            check_operator(&op, &new_sp).await?;

            let catalog = self.ctx.get_catalog(self.plan.catalog.as_str()).await?;
            let mut new_table_meta = table_info.meta.clone();
            new_table_meta.storage_params = Some(new_sp);

            // Committing reads the current snapshot and writes a new one. Do that with the new
            // connection: the old one may no longer be usable, which is why it is being replaced.
            let table_with_new_connection = if FuseTable::try_from_table(table.as_ref()).is_ok() {
                let mut new_table_info = table_info.clone();
                new_table_info.meta.storage_params = new_table_meta.storage_params.clone();
                Some(FuseTable::create_without_refresh_table_info(
                    new_table_info,
                    self.ctx.get_settings().get_s3_storage_class()?,
                )?)
            } else {
                None
            };
            let commit_table = match &table_with_new_connection {
                Some(fuse_table) => fuse_table.as_ref() as &dyn Table,
                None => table.as_ref(),
            };

            commit_table_meta(&self.ctx, commit_table, new_table_meta, catalog, |_, _| {}).await?;

            Ok(PipelineBuildResult::create())
        })
    }
}
