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
use databend_common_exception::ErrorCodeResultExt;
use databend_common_exception::Result;
use databend_common_management::meta_service_error;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::StageType;
use databend_common_meta_app::schema::TaggableObject;
use databend_common_meta_app::tenant::Tenant;
use databend_common_sql::plans::DropUserPlan;
use databend_common_users::UserApiProvider;
use databend_meta_client::types::MatchSeq;
use log::debug;

use crate::interpreters::Interpreter;
use crate::interpreters::common::purge_stage;
use crate::interpreters::interpreter_object_tag::cleanup_object_tags;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextQueryIdentity;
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

    async fn purge_stage_and_drop_user(&self, tenant: &Tenant) -> Result<()> {
        const MAX_DROP_ATTEMPTS: usize = 3;

        let user = &self.plan.user;
        let user_mgr = UserApiProvider::instance();
        let user_api = user_mgr.user_api(tenant);
        let mut original_account = None;

        // Re-read after the last CAS miss too, to preserve the missing-user semantics.
        for attempt in 0..=MAX_DROP_ATTEMPTS {
            let existing = match user_mgr.get_meta_user(tenant, user.clone()).await {
                Ok(existing) => existing,
                Err(err) if self.plan.if_exists && err.code() == ErrorCode::UNKNOWN_USER => {
                    return Ok(());
                }
                Err(err) => return Err(err),
            };
            let stage_id = existing.data.stage_id;
            let account = (stage_id, existing.data.created_on);
            if *original_account.get_or_insert(account) != account || attempt == MAX_DROP_ATTEMPTS {
                break;
            }

            // Once all Query nodes allocate IDs, new accounts cannot reuse a legacy root.
            // Until then, do not purge name-based roots at all.
            let should_purge = if stage_id.is_some() {
                true
            } else if StageInfo::is_valid_prefix_name(&existing.data.name)
                && user_mgr.user_stage_instance_id_enabled(tenant).await?
            {
                // Remove the named-stage check when LegacyInternal support is removed.
                !user_mgr
                    .get_stage(tenant, "user")
                    .await
                    .or_unknown_stage()?
                    .is_some_and(|stage| stage.stage_type == StageType::LegacyInternal)
                    && !user_mgr.get_users(tenant).await?.iter().any(|other| {
                        other.name == existing.data.name
                            && other.hostname != existing.data.hostname
                            && other.stage_id.is_none()
                    })
            } else {
                false
            };
            // On storage failure leave the old account retryable.
            if should_purge {
                let stage = StageInfo::new_user_stage(&existing.data.name, stage_id);
                purge_stage(self.ctx.clone(), &stage).await?;
            }

            if user_api
                .drop_user_with_seq(user, MatchSeq::Exact(existing.seq))
                .await
                .map_err(meta_service_error)?
            {
                return Ok(());
            }
        }

        Err(ErrorCode::UnresolvableConflict(format!(
            "User {} changed while dropping it",
            user.display()
        )))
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

            // Keep storage cleanup scoped to single-tenant deployments. Configured users
            // cannot be dropped through SQL.
            let purge_stage = tenant == config.tenant_id
                && !config.common.management_mode
                && !config.common.internal_enable_sandbox_tenant
                && user_mgr.get_configured_user(&user.username).is_none();
            if purge_stage {
                self.purge_stage_and_drop_user(&tenant).await?;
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
