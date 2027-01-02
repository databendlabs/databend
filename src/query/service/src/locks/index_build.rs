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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_api::IndexApi;
use databend_common_meta_app::schema::secondary_index::BUILD_TTL;
use databend_common_meta_app::schema::secondary_index::BuildAction;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexId;
use databend_common_meta_app::tenant::Tenant;
use databend_common_users::UserApiProvider;
use databend_storages_common_session::IndexBuildGuard;
use uuid::Uuid;

use super::lease_keeper::LeaseKeeper;
use super::lease_keeper::LeaseOps;
use crate::sessions::QueryContext;
use crate::sessions::TableContextTableAccess;

struct BuildLease {
    tenant: Tenant,
    id: SecondaryIndexId,
    attempt: String,
}

impl BuildLease {
    async fn update(&self, action: BuildAction) -> Result<bool> {
        UserApiProvider::instance()
            .get_meta_store_client()
            .update_secondary_index_build(&self.tenant, &self.id, &self.attempt, action)
            .await
            .map_err(Into::into)
    }
}

#[async_trait::async_trait]
impl LeaseOps for BuildLease {
    async fn extend(&self) -> Result<()> {
        if !self.update(BuildAction::Renew).await? {
            return Err(ErrorCode::RefreshIndexError(
                "SECONDARY index build lease expired",
            ));
        }
        Ok(())
    }

    async fn delete(&self) -> Result<()> {
        self.update(BuildAction::Release).await?;
        Ok(())
    }

    fn description(&self) -> &str {
        &self.attempt
    }
}

#[derive(Debug)]
struct Guard {
    keeper: Arc<LeaseKeeper>,
    attempt: String,
}

impl IndexBuildGuard for Guard {
    fn attempt(&self) -> &str {
        &self.attempt
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.keeper.shutdown();
    }
}

pub(crate) async fn protect_index_build(
    ctx: &QueryContext,
    id: &SecondaryIndexId,
    seq: u64,
) -> Result<Arc<dyn IndexBuildGuard>> {
    let lease = BuildLease {
        tenant: ctx.get_tenant(),
        id: id.clone(),
        attempt: Uuid::new_v4().simple().to_string(),
    };
    if !lease.update(BuildAction::Register(seq)).await? {
        return Err(ErrorCode::TableVersionMismatched(
            "SECONDARY index changed before bulk load",
        ));
    }
    let guard = Arc::new(Guard {
        keeper: Arc::new(LeaseKeeper::default()),
        attempt: lease.attempt.clone(),
    });
    // An explicit transaction can outlive this query. Never keep its session
    // alive through the heartbeat. Meta also checks the lease at COMMIT.
    guard.keeper.start(BUILD_TTL, lease, ctx.weak_killer());
    Ok(guard)
}
