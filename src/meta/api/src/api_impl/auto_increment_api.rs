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

use std::collections::BTreeSet;

use databend_common_meta_app::schema::GetAutoIncrementNextValueReply;
use databend_common_meta_app::schema::GetAutoIncrementNextValueReq;
use databend_common_meta_app::tenant::Tenant;
use databend_meta_client::types::MetaError;
use databend_meta_client::types::MetaId;

use super::errors::AutoIncrementError;
use crate::meta_txn_error::MetaTxnError;

#[async_trait::async_trait]
pub trait AutoIncrementApi: Send + Sync {
    async fn get_auto_increment_next_value(
        &self,
        req: GetAutoIncrementNextValueReq,
    ) -> Result<Result<GetAutoIncrementNextValueReply, AutoIncrementError>, MetaTxnError>;

    /// Removes the AUTOINCREMENT counters of the temporary tables of the session with
    /// `temp_prefix`, or only those of `table_id` if it is given.
    async fn remove_temp_auto_increments(
        &self,
        tenant: &Tenant,
        temp_prefix: &str,
        table_id: Option<MetaId>,
    ) -> Result<(), MetaError>;

    /// Lists the temporary table prefixes of the sessions that have AUTOINCREMENT counters.
    async fn list_temp_auto_increment_prefixes(
        &self,
        tenant: &Tenant,
    ) -> Result<BTreeSet<String>, MetaError>;
}
