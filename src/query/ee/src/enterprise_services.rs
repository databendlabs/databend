// Copyright 2023 Databend Cloud
//
// Licensed under the Elastic License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use databend_common_config::InnerConfig;
use databend_common_exception::Result;
use databend_common_version::DATABEND_ENTERPRISE_LICENSE_PUBLIC_KEY;
use databend_enterprise_license::RealLicenseManager;
use databend_query::sessions::BuildInfoRef;

use crate::attach_table::RealAttachTableHandler;
use crate::data_mask::RealDatamaskHandler;
use crate::data_sharing::RealDataSharingHandler;
use crate::fail_safe::RealFailSafeHandler;
use crate::materialized_view::RealMaterializedViewHandler;
use crate::resource_management::init_resources_management;
use crate::row_access_policy::row_access_policy_handler::RealRowAccessPolicyHandler;
use crate::storage_encryption::RealStorageEncryptionHandler;
use crate::storages::fuse::operations::RealVacuumHandler;
use crate::stream::RealStreamHandler;
use crate::table_ref::RealTableRefHandler;

pub struct EnterpriseServices;
impl EnterpriseServices {
    #[async_backtrace::framed]
    pub async fn init(cfg: InnerConfig, version: BuildInfoRef) -> Result<()> {
        RealLicenseManager::init(
            cfg.query.tenant_id.tenant_name().to_string(),
            DATABEND_ENTERPRISE_LICENSE_PUBLIC_KEY,
        )?;
        RealStorageEncryptionHandler::init(&cfg, version)?;
        RealVacuumHandler::init()?;
        RealDatamaskHandler::init()?;
        RealDataSharingHandler::init()?;
        RealRowAccessPolicyHandler::init()?;
        RealMaterializedViewHandler::init()?;
        RealStreamHandler::init()?;
        RealTableRefHandler::init()?;
        RealAttachTableHandler::init()?;
        RealFailSafeHandler::init()?;
        init_resources_management(&cfg, version).await?;
        Ok(())
    }
}
