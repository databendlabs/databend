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

use databend_common_exception::Result;
use databend_common_meta_app::storage::S3StorageClass;
use databend_common_sql::binder::StageResolver;
use databend_common_sql::planner::binder::ddl::database::DEFAULT_S3_STORAGE_CLASS;
use databend_common_sql::planner::binder::ddl::database::DEFAULT_STORAGE_CONNECTION;
use databend_common_sql::planner::binder::ddl::database::DEFAULT_STORAGE_PATH;
use databend_common_sql::plans::AlterDatabasePlan;
use log::debug;

use crate::interpreters::Interpreter;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextQueryIdentity;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;

#[derive(Debug)]
pub struct AlterDatabaseInterpreter {
    ctx: Arc<QueryContext>,
    plan: AlterDatabasePlan,
}

impl AlterDatabaseInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: AlterDatabasePlan) -> Result<Self> {
        Ok(AlterDatabaseInterpreter { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for AlterDatabaseInterpreter {
    fn name(&self) -> &str {
        "AlterDatabaseInterpreter"
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            debug!("ctx.id" = self.ctx.get_id().as_str(); "alter_database_execute");
            let catalog = self.ctx.get_catalog(&self.plan.catalog).await?;
            let database = match catalog
                .get_database(&self.plan.tenant, &self.plan.database)
                .await
            {
                Ok(db) => db,
                Err(err) => {
                    if self.plan.if_exists
                        && err.code() == databend_common_exception::ErrorCode::UNKNOWN_DATABASE
                    {
                        return Ok(PipelineBuildResult::create());
                    }
                    return Err(err);
                }
            };

            // Merge provided options with the existing database options
            let mut merged_options = database.options().clone();
            for (key, value) in &self.plan.options {
                merged_options.insert(key.clone(), value.clone());
            }

            let connection_value = merged_options.get(DEFAULT_STORAGE_CONNECTION).cloned();
            let path_value = merged_options.get(DEFAULT_STORAGE_PATH).cloned();

            // Check if both options are present together in the final merged state
            // This ensures that after ALTER, the database still has both options configured
            if connection_value.is_some() != path_value.is_some() {
                return Err(databend_common_exception::ErrorCode::BadArguments(
                    "DEFAULT_STORAGE_CONNECTION and DEFAULT_STORAGE_PATH options must be used together",
                ));
            }

            let connection = if let Some(ref connection_name) = connection_value {
                match StageResolver::from_table_context(
                    self.ctx.clone(),
                    databend_common_users::UserApiProvider::instance(),
                    databend_common_config::GlobalConfig::instance()
                        .storage
                        .allow_insecure,
                )?
                .resolve_connection(connection_name)
                .await
                {
                    Ok(conn) => Some(conn),
                    Err(_) => {
                        return Err(databend_common_exception::ErrorCode::BadArguments(format!(
                            "Connection '{}' does not exist. Please create the connection first using CREATE CONNECTION",
                            connection_name
                        )));
                    }
                }
            } else {
                None
            };

            if let (Some(connection), Some(path)) = (connection, path_value.clone()) {
                let connection_name = connection_value
                    .as_deref()
                    .expect("connection name must exist when connection is Some");

                let uri_for_scheme =
                    databend_common_ast::ast::UriLocation::from_uri(path.clone(), BTreeMap::new())
                        .map_err(|e| {
                            databend_common_exception::ErrorCode::BadArguments(format!(
                                "Invalid storage path '{}': {}",
                                path, e
                            ))
                        })?;

                let path_protocol = uri_for_scheme.protocol.to_ascii_lowercase();
                let connection_protocol = connection.storage_type.to_ascii_lowercase();

                if path_protocol != connection_protocol {
                    return Err(databend_common_exception::ErrorCode::BadArguments(format!(
                        "{} protocol '{}' does not match connection '{}' protocol '{}'",
                        DEFAULT_STORAGE_PATH,
                        uri_for_scheme.protocol,
                        connection_name,
                        connection.storage_type
                    )));
                }

                let mut uri_location = databend_common_ast::ast::UriLocation::from_uri(
                    path.clone(),
                    connection.storage_params,
                )?;

                databend_common_sql::binder::ensure_inline_location_allowed(self.ctx.as_ref())
                    .await?;
                let storage_params = databend_common_sql::binder::parse_storage_params_from_uri(
                    &mut uri_location,
                    "when setting database DEFAULT_STORAGE_PATH",
                    databend_common_config::GlobalConfig::instance()
                        .storage
                        .allow_insecure,
                )
                .await
                .map_err(|e| {
                    if matches!(
                        e.code(),
                        databend_common_exception::ErrorCode::STORAGE_INSECURE
                            | databend_common_exception::ErrorCode::STORAGE_UNSUPPORTED
                    ) {
                        return e;
                    }
                    databend_common_exception::ErrorCode::BadArguments(format!(
                        "Invalid storage path '{}': {}",
                        path, e
                    ))
                })?;

                let storage_class = match merged_options.get(DEFAULT_S3_STORAGE_CLASS) {
                    Some(value) => value
                        .parse::<S3StorageClass>()
                        .map_err(databend_common_exception::ErrorCode::InvalidArgument)?,
                    None => self.ctx.get_settings().get_s3_storage_class()?,
                };
                databend_common_sql::binder::verify_external_location_privileges(&storage_params, storage_class)
                .await
                .map_err(|e| {
                    databend_common_exception::ErrorCode::BadArguments(format!(
                    "Failed to verify permissions for database default storage location '{}': {}",
                    path, e
                ))
                })?;
            }

            let expected_meta_seq = database.get_db_info().meta.seq;

            // Persist the fully merged options with CAS semantics in the meta store
            database
                .update_options(expected_meta_seq, merged_options)
                .await?;

            Ok(PipelineBuildResult::create())
        })
    }
}
