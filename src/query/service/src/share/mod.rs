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
use databend_common_users::UserApiProvider;
pub use databend_enterprise_features::data_sharing::*;

use crate::sessions::QueryContext;
use crate::sessions::TableContextLicense;

pub(crate) fn share_mgr(ctx: &QueryContext) -> Result<DataSharingHandlerWrapper> {
    get_data_sharing_handler(
        UserApiProvider::instance().get_meta_store_client(),
        ctx.get_license_key(),
    )
}
