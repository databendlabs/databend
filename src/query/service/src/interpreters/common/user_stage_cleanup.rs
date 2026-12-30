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

fn user_stage_cleanup_enabled(tenant: &Tenant) -> bool {
    let config = &GlobalConfig::instance().query;
    tenant == &config.tenant_id
        && !config.common.management_mode
        && !config.common.internal_enable_sandbox_tenant
}

/// Best-effort cleanup after Meta has committed deletion or replacement of the account.
pub(crate) async fn purge_retired_user_stage(
    ctx: Arc<QueryContext>,
    tenant: &Tenant,
    retired: Option<UserInfo>,
) {
    let Some(retired) = retired.filter(|_| user_stage_cleanup_enabled(tenant)) else {
        return;
    };
    // Name-based roots can be reused by another account.
    let Some(id) = retired.stage_id else {
        return;
    };
    let stage = StageInfo::new_user_stage(&retired.name, Some(id));
    // The storage operator retries transient errors. Log the exact prefix if cleanup
    // still fails, so it can be retried independently of the committed user write.
    if let Err(err) = purge_stage(ctx, &stage).await {
        warn!(
            "Failed to purge retired user stage {} for {}: {err}",
            stage.stage_prefix(),
            retired.identity().display(),
        );
    }
}
