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

use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::ResultExt;
use databend_common_management::meta_service_error;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::schema::TaggableObject;
use databend_common_sql::plans::DropUserPlan;
use databend_common_storage::StageFilesInfo;
use databend_common_users::UserApiProvider;
use databend_meta_client::types::MatchSeq;
use log::debug;

use crate::interpreters::Interpreter;
use crate::interpreters::RemoveUserStageInterpreter;
use crate::interpreters::interpreter_object_tag::cleanup_object_tags;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextQueryIdentity;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextTableAccess;

#[derive(Debug)]
pub struct DropUserInterpreter {
    ctx: Arc<QueryContext>,
    plan: DropUserPlan,
}

impl DropUserInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: DropUserPlan) -> Result<Self> {
        Ok(DropUserInterpreter { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for DropUserInterpreter {
    fn name(&self) -> &str {
        "DropUserInterpreter"
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            debug!("ctx.id" = self.ctx.get_id().as_str(); "drop_user_execute");

            let tenant = self.ctx.get_tenant();
            let user = &self.plan.user;
            let user_mgr = UserApiProvider::instance();
            let config = &GlobalConfig::instance().query;

            // The stage prefix contains only the username. A server serving multiple tenants
            // cannot tell which tenant owns the files. Also leave legacy names that cannot
            // be opened as stage prefixes, and built-in users, to the metadata-only path.
            let purge_stage = tenant == config.tenant_id
                && !config.common.management_mode
                && !config.common.internal_enable_sandbox_tenant
                && StageInfo::is_valid_prefix_name(&user.username)
                && user_mgr.get_configured_user(&user.username).is_none();
            if purge_stage {
                match user_mgr.get_meta_user(&tenant, user.clone()).await {
                    Ok(existing) => {
                        // Purge before deleting metadata: login can recreate a JWT user as
                        // soon as its record is gone. On storage failure, leave it retryable.
                        let check_aborting = || -> Result<()> {
                            self.ctx
                                .check_aborting()
                                .with_context(|| "while purging the user stage")
                        };
                        check_aborting()?;
                        let stage = StageInfo::new_user_stage(&user.username);
                        let prefix = stage.stage_prefix();
                        let files = StageFilesInfo {
                            path: prefix.trim_start_matches('/').to_string(),
                            ..Default::default()
                        };
                        // Use the application operator so an unused stage does not create a
                        // directory just to list it on filesystem storage.
                        let op = self.ctx.get_application_level_data_operator()?.operator();
                        RemoveUserStageInterpreter::remove_all(self.ctx.clone(), op, files, true)
                            .await?;
                        // The stage helper can return early on cancellation.
                        check_aborting()?;

                        let dropped = user_mgr
                            .user_api(&tenant)
                            .drop_user_with_seq(user, MatchSeq::Exact(existing.seq))
                            .await
                            .map_err(meta_service_error)?;
                        if !dropped {
                            return Err(ErrorCode::UnresolvableConflict(format!(
                                "User {} changed while dropping it",
                                user.display()
                            )));
                        }
                    }
                    Err(err) if self.plan.if_exists && err.code() == ErrorCode::UNKNOWN_USER => {}
                    Err(err) => return Err(err),
                }
            } else {
                user_mgr
                    .drop_user(&tenant, user.clone(), self.plan.if_exists)
                    .await?;
            }

            cleanup_object_tags(&tenant, TaggableObject::User { user: user.clone() }).await?;

            Ok(PipelineBuildResult::create())
        })
    }
}
