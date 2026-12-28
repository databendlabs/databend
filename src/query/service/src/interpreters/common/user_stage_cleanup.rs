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

use std::future::Future;
use std::sync::Arc;

use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCodeResultExt;
use databend_common_exception::Result;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::StageType;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::tenant::Tenant;
use databend_common_users::UserApiProvider;
use log::warn;

use super::purge_stage;
use crate::sessions::QueryContext;

pub(crate) fn user_stage_cleanup_enabled(tenant: &Tenant) -> bool {
    let config = &GlobalConfig::instance().query;
    tenant == &config.tenant_id
        && !config.common.management_mode
        && !config.common.internal_enable_sandbox_tenant
}

/// `dropping_host` still points to the stage during DROP. After replacement no
/// current legacy account with this name may be ignored, even at the same host.
pub(crate) async fn can_purge_user_stage(
    tenant: &Tenant,
    user: &UserInfo,
    dropping_host: Option<&str>,
) -> Result<bool> {
    if user.stage_id.is_some() {
        return Ok(true);
    }
    if !StageInfo::is_valid_prefix_name(&user.name) {
        return Ok(false);
    }
    // The rollout controls ID allocation, not DROP cleanup. While new accounts can
    // reuse this root, operators must serialize same-name DDL and writes: the user
    // record's sequence check cannot protect files written by a replacement.
    let user_mgr = UserApiProvider::instance();
    // LegacyInternal named stage `user` can address every legacy user prefix.
    if user_mgr
        .get_stage(tenant, "user")
        .await
        .or_unknown_stage()?
        .is_some_and(|stage| stage.stage_type == StageType::LegacyInternal)
    {
        return Ok(false);
    }
    Ok(!user_mgr.get_users(tenant).await?.iter().any(|other| {
        other.name == user.name
            && Some(other.hostname.as_str()) != dropping_host
            && other.stage_id.is_none()
    }))
}

pub(crate) async fn purge_replaced_user_stage(
    ctx: impl Future<Output = Result<Arc<QueryContext>>>,
    tenant: &Tenant,
    previous: Option<UserInfo>,
) {
    let Some(previous) = previous.filter(|_| user_stage_cleanup_enabled(tenant)) else {
        return;
    };
    let result: Result<()> = async {
        if can_purge_user_stage(tenant, &previous, None).await? {
            let stage = StageInfo::new_user_stage(&previous.name, previous.stage_id);
            purge_stage(ctx.await?, &stage).await?;
        }
        Ok(())
    }
    .await;
    // The replacement has committed. A cleanup failure must not report the write as failed.
    if let Err(err) = result {
        warn!(
            "Failed to purge the retired stage for user {} (stage_id {:?}): {err}",
            previous.identity().display(),
            previous.stage_id,
        );
    }
}
