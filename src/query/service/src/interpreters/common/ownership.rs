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

use databend_common_exception::Result;
use databend_common_management::RoleApi;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::tenant::Tenant;
use databend_common_users::RoleCacheManager;
use databend_common_users::UserApiProvider;

use crate::sessions::QueryContext;
use crate::sessions::TableContextAuthorization;
use crate::sessions::TableContextTableAccess;

fn table_owner(catalog_name: &str, db_id: u64, table_id: u64) -> OwnershipObject {
    OwnershipObject::Table {
        catalog_name: catalog_name.to_string(),
        db_id,
        table_id,
    }
}

/// Grant a newly created table or stream to the current role.
pub async fn grant_table_ownership(
    ctx: &QueryContext,
    catalog_name: &str,
    db_id: u64,
    table_id: u64,
) -> Result<()> {
    let Some(current_role) = ctx.get_current_role() else {
        return Ok(());
    };
    let tenant = ctx.get_tenant();
    UserApiProvider::instance()
        .role_api(&tenant)
        .grant_ownership(
            &table_owner(catalog_name, db_id, table_id),
            &current_role.name,
        )
        .await?;
    RoleCacheManager::instance().invalidate_cache(&tenant);
    Ok(())
}

/// Remove ownership after dropping a table or stream.
pub async fn revoke_table_ownership(
    tenant: &Tenant,
    catalog_name: &str,
    db_id: u64,
    table_id: u64,
) -> Result<()> {
    UserApiProvider::instance()
        .role_api(tenant)
        .revoke_ownership(&table_owner(catalog_name, db_id, table_id))
        .await?;
    RoleCacheManager::instance().invalidate_cache(tenant);
    Ok(())
}
