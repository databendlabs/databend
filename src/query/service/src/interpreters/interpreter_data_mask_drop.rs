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

use databend_common_exception::Result;
use databend_common_license::license::Feature;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_management::RoleApi;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_sql::plans::DropDatamaskPolicyPlan;
use databend_common_users::RoleCacheManager;
use databend_common_users::UserApiProvider;
use databend_common_users::security_policy_cache::PolicyType;
use databend_common_users::security_policy_cache::SecurityPolicyCacheManager;
use databend_enterprise_features::data_mask::get_datamask_handler;

use crate::interpreters::Interpreter;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextLicense;

pub struct DropDataMaskInterpreter {
    ctx: Arc<QueryContext>,
    plan: DropDatamaskPolicyPlan,
}

impl DropDataMaskInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: DropDatamaskPolicyPlan) -> Result<Self> {
        Ok(DropDataMaskInterpreter { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for DropDataMaskInterpreter {
    fn name(&self) -> &str {
        "DropDataMaskInterpreter"
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            LicenseManagerSwitch::instance()
                .check_enterprise_enabled(self.ctx.get_license_key(), Feature::DataMask)?;
            let meta_api = UserApiProvider::instance().get_meta_store_client();
            let handler = get_datamask_handler();
            let tenant = self.plan.tenant.clone();
            if let Some(policy_id) = handler
                .drop_data_mask(meta_api.clone(), self.plan.clone().into())
                .await?
            {
                SecurityPolicyCacheManager::instance().invalidate(
                    PolicyType::DataMask,
                    &tenant,
                    policy_id,
                );
                let role_api = UserApiProvider::instance().role_api(&tenant);
                role_api
                    .revoke_ownership(&OwnershipObject::MaskingPolicy { policy_id })
                    .await?;
                RoleCacheManager::instance().invalidate_cache(&tenant);
            }

            Ok(PipelineBuildResult::create())
        })
    }
}
