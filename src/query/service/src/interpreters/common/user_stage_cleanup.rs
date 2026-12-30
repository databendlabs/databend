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
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::tenant::Tenant;
use log::warn;

use super::purge_stage;
use crate::sessions::QueryContext;

pub(crate) fn user_stage_cleanup_enabled(tenant: &Tenant) -> bool {
    let config = &GlobalConfig::instance().query;
    tenant == &config.tenant_id
        && !config.common.management_mode
        && !config.common.internal_enable_sandbox_tenant
}

/// Name-based roots can be reused by another account, so never purge them automatically.
pub(crate) fn isolated_user_stage(user: &UserInfo) -> Option<StageInfo> {
    user.stage_id
        .map(|id| StageInfo::new_user_stage(&user.name, Some(id)))
}

pub(crate) async fn purge_replaced_user_stage(
    ctx: Arc<QueryContext>,
    tenant: &Tenant,
    previous: Option<UserInfo>,
) {
    let Some(previous) = previous.filter(|_| user_stage_cleanup_enabled(tenant)) else {
        return;
    };
    let Some(stage) = isolated_user_stage(&previous) else {
        return;
    };
    // The replacement has committed. A cleanup failure must not report the write as failed.
    if let Err(err) = purge_stage(ctx, &stage).await {
        warn!(
            "Failed to purge the retired stage for user {} (stage_id {:?}): {err}",
            previous.identity().display(),
            previous.stage_id,
        );
    }
}
